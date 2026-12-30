"""Shared one-line quote formatting for get_quote, freshness stamps, and market watch.

Prices render in each instrument's listing currency (HK$, £, ¥, …) with
thousands grouping, so a USD price keeps its ``$``. Per-line venue phase
(overnight/pre/post/lunch/closed) is surfaced from the exchange calendar. Every protocol
lookup is wrapped so a bad symbol degrades to US/``$`` formatting — the
formatter must never raise (it sits in tool-output paths and the market-watch
middleware).
"""

from datetime import datetime, timedelta, timezone
from typing import Any, NamedTuple, Optional

from src.data_client.freshness import Freshness, FreshnessLabel, is_live, measure_quote
from src.data_client.instrument_clock import clock_for_ref
from src.packs.finance.quote_session import pre_market_move, pre_open_base
from market_protocol import AssetClass, InstrumentRef, MarketPhase, Tier, display_spelling
from market_protocol.freshness import QUOTE_LIVE_S

from .currency import fmt_money
from .display import (
    _is_us_clock,
    _keeps_us_session,
    price_text,
    resolve_ref,
    venue_local_time,
    venue_phase,
    with_price_currency,
    zone_label,
)
from .utils import finite_or_none, get_market_session
from src.packs.finance.market_hours import ET

_SESSION_LABELS = {
    "OVERNIGHT": "overnight",
    "PRE_MARKET": "pre-market",
    "REGULAR_HOURS": "market open",
    "AFTER_HOURS": "after-hours",
    "CLOSED": "market closed",
}

# How a row or series that is not current is named in tool text. "live" is
# absent on purpose: a current one says nothing. A quote whose provider declares
# no tier reads as unknown rather than assumed current, since an unearned "live"
# is the one label the agent must never read.
FRESHNESS_WORDS: dict[FreshnessLabel, str] = {
    FreshnessLabel.DELAYED: "delayed 15m",
    FreshnessLabel.STALE: "stale",
    FreshnessLabel.INCOMPLETE: "incomplete",
    FreshnessLabel.UNKNOWN: "freshness unknown",
}


def freshness_words(
    freshness: Freshness | dict[str, Any], tier: Any, *,
    printed: Optional[datetime] = None, at: Optional[datetime] = None,
) -> Optional[str]:
    """How a row that is not current is named; None for one that is.

    Only a feed that declares the 15 minutes is called delayed by them. Any
    other behind the live window has a listing that has not traded, or fell
    quiet itself, and is named by its price's age. *printed* is when
    the shown price traded (:func:`print_time`): the freshness is measured to
    the row's newest stamp, which a quote update moves without a trade.
    """
    if isinstance(freshness, Freshness):
        freshness = freshness.model_dump(mode="json")
    label, newest = freshness.get("label"), freshness.get("actual_latest")
    if label == FreshnessLabel.DELAYED and tier != Tier.DELAYED_15M and freshness.get("measured") and newest:
        since = printed.timestamp() if printed else newest / 1000
        age_s = (at or datetime.now(timezone.utc)).timestamp() - since
        return f"last price {max(1, round(age_s / 60))}m ago"
    return FRESHNESS_WORDS.get(label)


def inside_delay(freshness: dict[str, Any]) -> bool:
    """A delayed row measured behind is still inside its delay, so after the
    close it predates the session's final print."""
    return freshness.get("label") == FreshnessLabel.DELAYED and bool(freshness.get("measured"))


def close_settled(phase: Optional[MarketPhase], freshness: dict[str, Any]) -> bool:
    """Whether a listing's regular close is final in venue *phase*: the regular
    session is over (an after-hours venue is not closed, but its close is set)
    and the row is not still inside a delay that predates it."""
    return phase not in (None, MarketPhase.REGULAR, MarketPhase.LUNCH) and not inside_delay(freshness)


def holds_close(freshness: dict[str, Any]) -> bool:
    """Whether a row on a closed venue holds the session's final price: a current
    or delayed one does, unless it is still inside its delay."""
    return (
        bool(freshness.get("closed"))
        and freshness.get("label") in (FreshnessLabel.LIVE, FreshnessLabel.DELAYED)
        and not inside_delay(freshness)
    )


def current_price(snap: dict[str, Any]) -> Optional[float]:
    """Best available finite current price: last trade if present, else session close.

    Non-finite values (NaN from a forming bar) count as missing so callers'
    existing None handling skips them instead of rendering "$nan".
    """
    for key in ("last_trade_price", "price"):
        value = finite_or_none(snap.get(key))
        if value is not None:
            return value
    return None


def current_figures(
    snap: dict[str, Any], at: Optional[datetime] = None,
) -> tuple[Optional[float], Optional[float], Optional[float]]:
    """The displayed price, change and percent, all for the same session."""
    early = pre_market_move(snap, at)
    if early:
        return early.price, early.change, early.percent
    return current_price(snap), finite_or_none(snap.get("change")), finite_or_none(snap.get("change_percent"))


class _Row(NamedTuple):
    """One snapshot row read once: its listing and how current it is.

    The price, suffix and stamp renderers all take this, so a block resolves
    each symbol and measures each row a single time.
    """

    snap: dict[str, Any]
    ref: Optional[InstrumentRef]
    freshness: Freshness


def _measure(
    snap: dict[str, Any], ref: Optional[InstrumentRef], at: Optional[datetime]
) -> Freshness:
    """Measured freshness of one row; ``unknown`` on any failure.

    ``as_of`` (the provider's print time) is what makes the measurement real;
    without it the label degrades to the declared tier with ``measured`` false.
    """
    try:
        return measure_quote(
            str(snap.get("symbol") or ""),
            snap.get("as_of"),
            snap.get("tier"),
            is_index=ref is not None and ref.asset_class is AssetClass.INDEX,
            regular_only=bool(snap.get("regular_only")),
            now=at,
            source=snap.get("source") or snap.get("publisher"),
        )
    except Exception:
        return Freshness(label="unknown", measured=False)


def _ref_of(
    snap: dict[str, Any], asset_class: Optional[AssetClass] = None
) -> Optional[InstrumentRef]:
    """The row's listing, read as the class it is known to be.

    A bare ticker that is also an index alias reads as the index unless told
    otherwise, and the index clock calls the stock COMP's after-hours print
    closed. The row's own ``asset_class`` wins, then the caller's *asset_class*
    (the endpoint it asked); only a row neither names is autodetected.
    """
    declared = snap.get("asset_class")
    if declared:
        try:
            asset_class = AssetClass(declared)
        except ValueError:
            pass
    return with_price_currency(resolve_ref(snap.get("symbol"), asset_class), snap.get("currency"))


def _row(
    snap: dict[str, Any],
    at: Optional[datetime] = None,
    asset_class: Optional[AssetClass] = None,
) -> _Row:
    """Read *snap* once. A row :func:`stamp_quote` already stamped keeps that
    measurement rather than taking a second one."""
    ref = _ref_of(snap, asset_class)
    stamped = snap.get("freshness")
    if isinstance(stamped, dict):
        try:
            return _Row(snap, ref, Freshness.model_validate(stamped))
        except Exception:
            pass
    return _Row(snap, ref, _measure(snap, ref, at))


def _symbol_label(snap: dict[str, Any]) -> str:
    """The row's symbol in our spelling (``600519.SH`` for a vendor's ``.SS``)."""
    symbol = snap.get("symbol")
    if not symbol:
        return "?"
    try:
        return display_spelling(str(symbol))
    except Exception:
        return str(symbol)


def print_clock(ref: Optional[InstrumentRef], at: Optional[datetime]) -> Optional[str]:
    """``2026-11-03 16:04:18 ET``: *at* on the listing's own clock, ET for a US
    listing; None with no time, no listing or on any failure."""
    if at is None:
        return None
    try:
        local = venue_local_time(ref, at)
        if local is None:
            return None
        return f"{local:%Y-%m-%d %H:%M:%S} {'ET' if _is_us_clock(ref) else zone_label(local)}"
    except Exception:
        return None


def _venue_clock(ref: Optional[InstrumentRef], at: Optional[datetime]) -> Optional[str]:
    """:func:`print_clock` for a foreign listing; None for a US one, whose clock
    the block's ET header already carries."""
    return None if _is_us_clock(ref) else print_clock(ref, at)


def quote_freshness(
    snap: dict[str, Any],
    at: Optional[datetime] = None,
    *,
    asset_class: Optional[AssetClass] = None,
) -> Freshness:
    """Measured freshness of one snapshot row; ``unknown`` on any failure.

    Never raises: every caller sits in tool-output or middleware paths.
    """
    return _row(snap, at, asset_class).freshness


def print_time(snap: dict[str, Any]) -> Optional[datetime]:
    """When the row's shown price printed, as an aware datetime.

    That is the last trade's own stamp (``last_trade_at``, Unix ms) when the
    last trade is the price, else the row's ``as_of``. A thin name's newest
    stamp can be a quote update twenty minutes after its last trade.
    """
    traded = finite_or_none(snap.get("last_trade_price")) is not None
    as_of = (snap.get("last_trade_at") if traded else None) or snap.get("as_of")
    if not isinstance(as_of, (int, float)) or as_of <= 0:
        return None
    try:
        return datetime.fromtimestamp(as_of / 1000, tz=timezone.utc)
    except Exception:
        return None


# How long after the bell the closing auction's print can report.
CLOSING_CROSS_REPORT = timedelta(seconds=10)


def print_phase(
    ref: Optional[InstrumentRef], at: datetime, *, cross: bool = True
) -> Optional[MarketPhase]:
    """The phase a print at *at* belongs to; None on any failure.

    A print in the seconds after the close is the closing auction's, which
    crosses at the close and reports a moment later; *cross* False is a
    caller that knows the print is not the auction's.
    """
    phase = venue_phase(ref, at)
    if (
        cross
        and phase is MarketPhase.POST
        and venue_phase(ref, at - CLOSING_CROSS_REPORT) is MarketPhase.REGULAR
    ):
        return MarketPhase.REGULAR
    return phase


def _session_day(ref: Optional[InstrumentRef], at: Optional[datetime]) -> Optional[str]:
    """The day *at* (default now) belongs to among the listing's sessions
    (``InstrumentClock.session_date_of``); None on any failure."""
    if ref is None:
        return None
    try:
        moment = at or datetime.now(timezone.utc)
        return clock_for_ref(ref).session_date_of(int(moment.timestamp() * 1000))
    except Exception:
        return None


def holds_last_print(
    snap: dict[str, Any], ref: Optional[InstrumentRef], at: Optional[datetime] = None
) -> bool:
    """Whether a row on an overnight venue has no print in tonight's session.

    Many listings trade nothing overnight. Such a row holds its last print: not
    a moving price, and not stale for lacking a newer one.
    """
    now = at or datetime.now(timezone.utc)
    if venue_phase(ref, now) is not MarketPhase.OVERNIGHT:
        return False
    printed = print_time(snap)
    return (
        printed is None
        or venue_phase(ref, printed) is not MarketPhase.OVERNIGHT
        or _session_day(ref, printed) != _session_day(ref, now)
    )


def price_clock(
    snap: dict[str, Any],
    ref: Optional[InstrumentRef],
    freshness: Freshness | dict[str, Any],
    at: Optional[datetime] = None,
) -> Optional[str]:
    """Venue-local stamp for a row, at its print time when the provider gave one.

    A US row is stamped only when its price printed before the ET header's
    moment: it is closed or delayed, or its feed is live but a thin name's last
    trade is older than the live window while its quote keeps moving.
    """
    printed = print_time(snap)
    now = at or datetime.now(timezone.utc)
    if _is_us_clock(ref) and (
        printed is None
        or (is_live(freshness) and (now - printed).total_seconds() <= QUOTE_LIVE_S)
    ):
        return None
    return print_clock(ref, printed or now)


def block_clock(
    snaps: list[dict[str, Any]],
    at: datetime,
    *,
    asset_class: Optional[AssetClass] = None,
) -> Optional[str]:
    """Retrieval clock for a block of quotes, in the time its rows share.

    ET when every row is a US listing, the venue's own clock when every row
    trades on one foreign venue, and None for a mixed block: no venue's clock
    is neutral there, so the reader's own time stands in. Never raises.
    """
    try:
        refs = [_ref_of(s, asset_class) for s in snaps]
        if all(_is_us_clock(r) for r in refs):
            return at.astimezone(ET).strftime("%Y-%m-%d %H:%M:%S ET")
        if None not in refs and len({r.tz for r in refs}) == 1:
            return _venue_clock(refs[0], at)
    except Exception:
        pass
    return None


def stamp_quote(
    snap: dict[str, Any],
    at: Optional[datetime] = None,
    *,
    ref: Optional[InstrumentRef] = None,
) -> dict[str, Any]:
    """What a quote artifact row says about its own freshness.

    The declared ``tier``, the ``freshness`` measured at *at*, the publisher,
    and a venue-local ``as_of_local`` clock: the print time when the provider
    gave one, else the retrieval clock with ``printed`` false, since the
    artifact's ET header does not locate a foreign or delayed print. *ref*
    names the listing when the row's own spelling may not.
    """
    if ref is None:
        ref = _ref_of(snap)
    printed = print_time(snap)
    local = _venue_clock(ref, printed or at or datetime.now(timezone.utc))
    return {
        "tier": snap.get("tier"),
        # *at* stays None when unset so measure_quote reads its own clock.
        "freshness": _measure(snap, ref, at).model_dump(mode="json"),
        **({"source": snap["source"]} if snap.get("source") else {}),
        **({"regular_only": True} if snap.get("regular_only") else {}),
        **({"as_of_local": local, "printed": printed is not None} if local else {}),
    }


def stamp_provider_quote(
    quote: dict[str, Any], symbol: str, ref: Optional[InstrumentRef] = None
) -> dict[str, Any]:
    """:func:`stamp_quote` for a financial provider's quote row.

    These rows are not snapshots: they declare no tier, and only some providers
    carry a print time (``timestamp``, epoch seconds). Whatever is missing is
    reported as missing rather than assumed current.
    """
    ts = quote.get("timestamp")
    as_of = int(ts * 1000) if isinstance(ts, (int, float)) and ts > 0 else None
    row = {"symbol": symbol, "as_of": as_of, "tier": quote.get("tier"), "source": quote.get("source")}
    return stamp_quote(row, ref=ref)


def _venue_suffix(row: _Row, at: Optional[datetime] = None) -> str:
    """Per-line suffix: phase, freshness, and/or venue-local clock; '' on failure.

    A non-regular phase (overnight/pre/post/lunch/closed/halted) is surfaced so an
    off-hours quote doesn't read as a live regular-session price, and a quote
    the provider does not serve in realtime says so on its own line. Non-US
    listings additionally carry their market-local clock — at the print time
    when the row has one, so a delayed price is located in venue time rather
    than at retrieval time.
    """
    try:
        if row.ref is None:
            return ""
        phase = venue_phase(row.ref, at)
        if phase is None:  # calendar unreadable — omit the suffix
            return ""
        parts = [] if phase == MarketPhase.REGULAR else [phase.value]
        words = freshness_words(row.freshness, row.snap.get("tier"), printed=print_time(row.snap), at=at)
        if words:
            parts.append(words)
        clock = price_clock(*row, at)
        if clock:
            parts.append(clock)
        return f" ({', '.join(parts)})" if parts else ""
    except Exception:
        return ""


def _fmt_volume(vol: int) -> str:
    if vol >= 1_000_000_000:
        return f"{vol / 1_000_000_000:.1f}B"
    if vol >= 1_000_000:
        return f"{vol / 1_000_000:.1f}M"
    if vol >= 1_000:
        return f"{vol / 1_000:.1f}K"
    return str(vol)


def _rolled_before_open(row: _Row, at: Optional[datetime]) -> bool:
    """Whether the row has rolled to the trade date in progress
    (:func:`pre_open_base`), so its change is measured from the close that
    just ended whenever its price printed."""
    base = pre_open_base(row.snap, venue_phase(row.ref, at))
    return base is not None and base.rolled


def _line(row: _Row, prev_price: Optional[float], at: Optional[datetime]) -> str:
    snap = row.snap
    parts = [_symbol_label(snap)]
    price, _, pct = current_figures(snap, at)
    if price is not None:
        parts.append(price_text(price, row.ref))
    # A coin's vendors close its day at 00:00 UTC and report its volume as
    # money in the quote currency, not as a count of coins.
    coin = row.ref is not None and row.ref.asset_class is AssetClass.CRYPTO
    if pct is not None:
        # A print from an earlier venue day carries that session's move,
        # unless the row has rolled and measures it from that session's close.
        printed = _session_day(row.ref, print_time(snap) or at)
        today = _session_day(row.ref, at)
        if coin:
            day = "since 00:00 UTC"
        elif printed and today and printed != today and not _rolled_before_open(row, at):
            day = f"on {printed}"
        else:
            day = "today"
        parts.append(f"{'+' if pct >= 0 else ''}{pct:.2f}% {day}")
    vol = finite_or_none(snap.get("volume"))
    if vol:
        parts.append(f"vol {fmt_money(vol, row.ref.price_currency) if coin else _fmt_volume(int(vol))}")
    if prev_price and price is not None and prev_price > 0:
        delta_pct = (price - prev_price) / prev_price * 100
        parts.append(f"({'+' if delta_pct >= 0 else ''}{delta_pct:.2f}% since last check)")
    return "  ".join(parts) + _venue_suffix(row, at)


def format_quote_line(
    snap: dict[str, Any],
    prev_price: Optional[float] = None,
    at: Optional[datetime] = None,
    *,
    asset_class: Optional[AssetClass] = None,
) -> str:
    """One line per symbol: 'NVDA  $233.45  +2.31% today  vol 187.2M  (closed)'."""
    return _line(_row(snap, at, asset_class), prev_price, at)


def format_quote_block(
    snaps: list[dict[str, Any]],
    prev_prices: Optional[dict[str, float]] = None,
    at: Optional[datetime] = None,
    *,
    asset_class: Optional[AssetClass] = None,
) -> str:
    """Multi-symbol block with a retrieval header line.

    The header clock is when the block was built, not when any price printed —
    a delayed row says so on its own line and carries the print time there, so
    the header never has to stand in for a freshness the quotes don't have. The
    US session label rides the header only when every symbol is a US listing; a
    mixed/foreign block drops it (the US-Eastern phase is meaningless for a
    non-US venue). *asset_class* is the endpoint the rows came from, for a row
    that does not name its own.
    """
    rows = [_row(s, at, asset_class) for s in snaps]
    session_name, now_et = get_market_session(at)
    clock = now_et.strftime("%Y-%m-%d %H:%M:%S ET")
    if all(_keeps_us_session(r.ref) for r in rows):
        label = _SESSION_LABELS.get(session_name, session_name.lower())
        header = f"Retrieved {clock} ({label})"
    else:
        header = f"Retrieved {clock}"
    prev_prices = prev_prices or {}
    lines = [_line(r, prev_prices.get(r.snap.get("symbol", "")), at) for r in rows]
    return "\n".join([header, *lines])


def _venue_is_live(ref: Optional[InstrumentRef], session_name: str,
                   at: Optional[datetime] = None) -> bool:
    """True when the listing's own venue is in a tradeable phase right now.

    US listings keep the US-session gate; every other venue is judged by its
    own calendar, so a Shanghai quote isn't suppressed because New York is
    shut — and isn't stamped "live" at 22:30 Shanghai because New York is open.
    Unreadable calendar → fall back to the US gate rather than dropping the
    quote.
    """
    if ref is None or _keeps_us_session(ref):
        return session_name != "CLOSED"
    phase = venue_phase(ref, at)
    if phase is None:
        return session_name != "CLOSED"
    return phase not in (MarketPhase.CLOSED, MarketPhase.HALTED)


def _stamp_entry(row: _Row, at: Optional[datetime] = None) -> str:
    """'NVDA $233.45 (+2.31%) @ 2026-07-01 10:30:00 CST' for one stamped row."""
    snap = row.snap
    price, _, pct = current_figures(snap, at)
    text = f"{_symbol_label(snap)} {price_text(price, row.ref)}"
    if pct is not None:
        text += f" ({'+' if pct >= 0 else ''}{pct:.2f}%)"
    clock = price_clock(*row, at)
    if clock:
        text += f" @ {clock}"
    return text


def build_live_stamp(
    snaps: list[dict[str, Any]],
    at: Optional[datetime] = None,
    *,
    asset_class: Optional[AssetClass] = None,
) -> Optional[str]:
    """Freshness-split header for existing tools; None when no snap's venue is open.

    Only a quote that :func:`is_live` reaches the ``[Live: …]`` group. Every
    other row is grouped under the words its own measurement earned
    (``[Delayed 15m: …]``, ``[Last price 6m ago: …]``, ``[Stale: …]``,
    ``[Freshness unknown: …]``), so an
    hours-old print never reads as fifteen minutes behind. Each snapshot is
    gated and clocked by its OWN venue (matching :func:`format_quote_block`):
    non-US quotes carry their exchange-local stamp at the print time, and the
    trailing ET session line is emitted only when every quote in the live group
    is a US listing. A row whose venue the calendar has closed (a US holiday
    inside the session gate's hours) is no quote of an open venue.
    *asset_class* is the endpoint the rows came from, for a row that does not
    name its own. An overnight row with no print tonight holds its last one,
    as a closed venue's does, so it is not a quote of an open venue either.
    """
    session_name, now_et = get_market_session(at)
    rows = [_row(s, at, asset_class) for s in snaps if current_price(s) is not None]
    open_now = [
        r for r in rows
        if _venue_is_live(r.ref, session_name, at)
        and not r.freshness.closed
        and not holds_last_print(r.snap, r.ref, at)
    ]
    if not open_now:
        return None

    stamps = []
    live = [r for r in open_now if is_live(r.freshness)]
    if live:
        quotes = ", ".join(_stamp_entry(r, at) for r in live)
        if all(_is_us_clock(r.ref) for r in live):
            label = ""
            if all(_keeps_us_session(r.ref) for r in live):
                label = f", {_SESSION_LABELS.get(session_name, session_name.lower())}"
            stamps.append(f"[Live: {quotes} — as of {now_et.strftime('%H:%M:%S ET')}{label}]")
        else:
            stamps.append(f"[Live: {quotes}]")
    unknown = FRESHNESS_WORDS[FreshnessLabel.UNKNOWN]
    groups: dict[str, list[_Row]] = {words: [] for words in FRESHNESS_WORDS.values()}
    for r in open_now:
        if not is_live(r.freshness):
            words = freshness_words(r.freshness, r.snap.get("tier"), printed=print_time(r.snap), at=at) or unknown
            groups.setdefault(words, []).append(r)
    for words, group in groups.items():
        if group:
            entries = ", ".join(_stamp_entry(r, at) for r in group)
            stamps.append(f"[{words[:1].upper()}{words[1:]}: {entries}]")
    return "\n".join(stamps)
