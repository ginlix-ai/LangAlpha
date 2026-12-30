"""The company overview's quote section, as the agent reads it.

The snapshot row's session split (regular close, the extended-hours trade off
it, the day's move) when the snapshot priced, else the provider quote, titled
by how current the shown row is.
"""

from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

from market_protocol import InstrumentRef, MarketPhase

from .currency import DisplaySpec, fmt_count, fmt_price, fmt_quote, quote_spec
from .display import _keeps_us_session, _market_status_line, venue_phase
from .quote_format import (
    close_settled,
    current_price,
    freshness_words,
    holds_close,
    holds_last_print,
    price_clock,
    print_phase,
    print_time,
    stamp_provider_quote,
    stamp_quote,
)
from .utils import finite_or_none, get_market_session
from src.data_client.normalize import change_from, minor_unit_places
from src.packs.finance.quote_session import OVERNIGHT_STATUS, pre_market_move, pre_open_base, session_status
from src.packs.finance.market_hours import ET

if TYPE_CHECKING:
    from .company import CompanyInputs

# A snapshot's market_status -> the "Market Status:" label.
_STATUS_LABELS = {
    "overnight_trading": "Overnight",
    "early_trading": "Pre-Market",
    "open": "Regular Hours",
    "late_trading": "After-Hours",
    "closed": "Market Closed",
}

# A row's market_status -> what an extended-hours last trade is called while
# it holds, and the session whose change the trade carries. After the late
# session ends its print is still the last trade, overnight too, until the
# listing trades again.
_STATUS_SESSIONS = {
    "early_trading": ("Pre-Market", "early_trading"),
    "late_trading": ("After-Hours", "late_trading"),
    "closed": ("Last Extended-Hours", "late_trading"),
    "overnight_trading": ("Last Extended-Hours", "late_trading"),
}
# A trade the print's own time places overnight.
_OVERNIGHT_TRADE = ("Overnight", "overnight_trading")


def quote_precision(cur: DisplaySpec, symbol: str) -> DisplaySpec:
    """`cur` widened by the places a minor-unit listing needs in its major unit.

    A 0.35p move is £0.0035: at the currency's own two places it would read +0.00.
    """
    return cur._replace(decimals=cur.decimals + minor_unit_places(symbol))


def plus(value: float) -> str:
    return "+" if value >= 0 else ""


def kv_table(rows: List[Tuple[str, str]]) -> List[str]:
    return ["| Metric | Value |", "|--------|-------|", *(f"| {m} | {v} |" for m, v in rows)]


def _as_served(snap: Dict[str, Any], phase: Optional[MarketPhase]) -> Dict[str, Any]:
    """*snap* with the session it is served under (:func:`session_status`)."""
    status = session_status(snap, phase)
    return {**snap, "market_status": status} if status else snap


def _official_close(snap: Dict[str, Any], phase: Optional[MarketPhase]) -> Optional[float]:
    """The last official close: before the open :func:`pre_open_base`'s, else the row's price."""
    base = pre_open_base(snap, phase)
    close = base.close if base is not None else None
    return close if close is not None else finite_or_none(snap.get("price"))


def _quote_detail_rows(
    cur: DisplaySpec, open_: Any, prev_close: Any, low: Any, high: Any,
    year_low: Any, year_high: Any, volume: Any, avg_volume: Any,
) -> List[Tuple[str, str]]:
    rows = []
    if open_:
        rows.append(("Open", fmt_quote(open_, cur)))
    if prev_close:
        rows.append(("Previous Close", fmt_quote(prev_close, cur)))
    if low and high:
        rows.append(("Day Range", f"{fmt_quote(low, cur)} - {fmt_quote(high, cur)}"))
    if year_low and year_high:
        rows.append(("52-Week Range", f"{fmt_quote(year_low, cur)} - {fmt_quote(year_high, cur)}"))
    if volume:
        vol_str = fmt_count(volume)
        rows.append(("Volume", f"{vol_str} (Avg: {fmt_count(avg_volume)})" if avg_volume else vol_str))
    return rows


def _extended_session(
    snap: Dict[str, Any], ref: Optional[InstrumentRef], close: Optional[float] = None,
) -> Optional[Tuple[str, str]]:
    """``(label, session)`` for a last trade that is an extended-hours print.

    *close* is the last official close (default the row's price). Only a
    snapshot that names its session (the data service's US rows) is labeled, by
    that session, and only when the trade moved off the close: an odd-lot
    print a cent off it, with no move of its session, is no extended trade.
    A row that names none is never labeled, even with a print in New York's
    night: it may be a foreign listing's daytime trade.

    The print's own phase (:func:`print_phase`) overrides the status where
    the status cannot tell: a print overnight is an overnight trade, and one
    in regular hours, the closing cross included, is no extended trade. A
    print in the seconds after the bell that the vendor's after-hours move
    confirms is an after-hours trade, not the cross, which prints the close.
    """
    named = _STATUS_SESSIONS.get(snap.get("market_status") or "")
    last = finite_or_none(snap.get("last_trade_price"))
    if close is None:
        close = finite_or_none(snap.get("price"))
    if named is None or last is None or last == close:
        return None
    printed = print_time(snap)
    cross = not finite_or_none(snap.get("late_trading_change"))
    phase = print_phase(ref, printed, cross=cross) if printed is not None else None
    if phase is MarketPhase.REGULAR:
        return None
    if phase is MarketPhase.OVERNIGHT:
        named = _OVERNIGHT_TRADE
    return None if finite_or_none(snap.get(f"{named[1]}_change")) == 0 else named


def price_note(snap: Dict[str, Any], ref: Optional[InstrumentRef]) -> str:
    """The headline price's note when it is an extended-hours trade; '' otherwise."""
    phase = venue_phase(ref)
    snap = _as_served(snap, phase)
    extended = _extended_session(snap, ref, _official_close(snap, phase))
    if extended is None:
        return ""
    if extended[1] == "overnight_trading":
        return " (overnight trade; see Quote)"
    return " (extended-hours trade; see Quote)"


def _running_price_lines(snap: Dict[str, Any], ref: Optional[InstrumentRef], cur: DisplaySpec) -> List[str]:
    """The last trade and its move from the previous close, until the session settles.

    Until then the snapshot's close is a running figure behind the last trade,
    and before the open there is none yet.
    """
    price = current_price(snap)
    named = _extended_session(snap, ref)
    printed = print_time(snap)
    if named and named[1] == "early_trading" and printed and printed.astimezone(ET).date() < datetime.now(ET).date():
        named = None  # no pre-market trade yet: the last one is a previous day's
    label = (named or ("Last", None))[0]
    change, change_pct = change_from(price, snap.get("previous_close")) if price is not None else (None, None)
    if change is None:
        change, change_pct = snap.get("change"), snap.get("change_percent")
    return [f"**{label} Price:** {fmt_price(price, cur)}", *_day_change_line(change, change_pct, cur), ""]


def _regular_close_line(snap: Dict[str, Any], reg_close: float, cur: DisplaySpec) -> str:
    line = f"**Regular Close:** {fmt_quote(reg_close, cur)}"
    reg_change = snap.get("regular_trading_change")
    reg_change_pct = snap.get("regular_trading_change_percent")
    if reg_change is not None and reg_change_pct is not None:
        sign = plus(reg_change)
        line += f" ({sign}{reg_change:.{cur.decimals}f} / {sign}{reg_change_pct:.3f}%)"
    return line


def _settled_price_lines(
    snap: Dict[str, Any], ref: Optional[InstrumentRef], reg_close: float, cur: DisplaySpec,
) -> List[str]:
    """The regular close, any extended-hours trade off it, and the day's move."""
    out = [_regular_close_line(snap, reg_close, cur)]
    last_price = snap.get("last_trade_price")

    extended = _extended_session(snap, ref, reg_close)
    if extended is not None:
        ext_label, session = extended
        ext_change = snap.get(f"{session}_change")
        ext_change_pct = snap.get(f"{session}_change_percent")
        if ext_change is not None and ext_change_pct is not None:
            sign = plus(ext_change)
            out.append(
                f"**{ext_label} Price:** {fmt_price(last_price, cur)} ({sign}{ext_change:.{cur.decimals}f} / {sign}{ext_change_pct:.3f}% from close)"
            )
        else:
            diff = last_price - reg_close
            diff_pct = (diff / reg_close * 100) if reg_close else 0
            sign = plus(diff)
            out.append(
                f"**{ext_label} Price:** {fmt_price(last_price, cur)} ({sign}{diff:.{cur.decimals}f} / {sign}{diff_pct:.2f}% from close)"
            )

    return out + _day_change_line(snap.get("change"), snap.get("change_percent"), cur) + [""]


def _day_change_line(change: Any, change_pct: Any, cur: DisplaySpec) -> List[str]:
    """The move from the previous close, as one line; none without both figures."""
    if change is None or change_pct is None:
        return []
    sign = plus(change)
    return [f"**Day Change (from prev close):** {sign}{change:.{cur.decimals}f} / {sign}{change_pct:.3f}%"]


def _quote_heading(
    freshness: Dict[str, Any], held: bool = False, tier: Any = None, printed: Optional[datetime] = None,
) -> str:
    """The quote section's title, naming any freshness short of current.

    Only a row measured or declared current is called real-time. A delayed one
    says so, and a provider quote that carries neither a tier nor a print time
    reads as unknown rather than borrowing the title. A row that holds the
    session's final price (:func:`holds_close`) is the last close, and a
    current one that has not traded overnight (*held*, :func:`holds_last_print`)
    says so: a stale or delayed row is named by its freshness first.
    """
    if holds_close(freshness):
        return "### Quote (last close)"
    words = freshness_words(freshness, tier, printed=printed)
    if held and not words:
        return "### Quote (no overnight trade)"
    return f"### Quote ({words})" if words else "### Real-Time Quote"


def _provider_price_line(fmp: Dict[str, Any], cur: DisplaySpec) -> Optional[str]:
    """The provider quote's price and move; a null field drops out, never 0."""
    price = finite_or_none(fmp.get("price"))
    if price is None:
        return None
    change = finite_or_none(fmp.get("change"))
    change_pct = finite_or_none(fmp.get("changePercentage"))
    move = [
        *([f"{plus(change)}{change:.{cur.decimals}f}"] if change is not None else []),
        *([f"{plus(change_pct)}{change_pct:.2f}%"] if change_pct is not None else []),
    ]
    line = f"**Price:** {fmt_price(price, cur)}"
    return f"{line} ({' / '.join(move)})" if move else line


def quote_lines(inp: "CompanyInputs") -> List[str]:
    """The quote: the snapshot's extended-hours breakdown when it priced, else
    the provider quote, titled by how current the shown row is."""
    snap = inp.snapshot if inp.has_snapshot else None
    fmp = inp.quote
    if snap is None and fmp is None:
        return []
    phase = venue_phase(inp.ref)
    if snap is not None:
        snap = _as_served(snap, phase)
    price = current_price(snap) if snap is not None else finite_or_none(fmp.get("price"))
    # The detail rows judge each figure's precision by its own size; the price
    # lines and their moves take the shown price's.
    base = quote_precision(inp.cur, inp.symbol)
    cur = quote_spec(base, price)
    session_name, current_time_et = get_market_session()
    # The line names the venue's session: a regular-only row keeps its own
    # status for its trades (:func:`session_status`), not for this.
    status = snap.get("market_status", "") if snap is not None else ""
    if phase is MarketPhase.OVERNIGHT:
        status = OVERNIGHT_STATUS
    label = _STATUS_LABELS.get(status, session_name.replace("_", " ").title())
    stamp = (
        stamp_quote(snap, ref=inp.ref) if snap is not None
        else stamp_provider_quote(fmp, inp.symbol, inp.ref)
    )
    freshness = stamp["freshness"]
    # US: snapshot/session label + ET clock. Non-US: phase from the exchange
    # calendar + exchange-local clock (the US-Eastern phase is meaningless for a
    # foreign listing; snapshot.market_status is US-centric).
    is_us = _keeps_us_session(inp.ref)
    held = snap is not None and is_us and holds_last_print(snap, inp.ref)
    out = [_quote_heading(freshness, held, stamp.get("tier"), print_time(snap) if snap is not None else None)]
    status_line = _market_status_line(
        inp.ref, is_us, label, current_time_et,
        price_clock(snap, inp.ref, freshness) if is_us and snap is not None
        else stamp.get("as_of_local") if stamp.get("printed") else None,
    )
    if status_line:
        out.append(status_line)
    out.append("")

    if snap is not None:
        early = pre_market_move(snap, current_time_et)
        reg_close = _official_close(snap, phase)
        if early:
            out += [
                f"**Pre-Market Price:** {fmt_price(early.price, cur)}",
                *_day_change_line(early.change, early.percent, cur), "",
            ]
            if not early.rolled:
                out += ["**Last regular session**", _regular_close_line(snap, early.close, cur), ""]
        elif reg_close is not None and close_settled(phase, freshness):
            out += _settled_price_lines(snap, inp.ref, reg_close, cur)
        else:
            out += _running_price_lines(snap, inp.ref, cur)
        # The snapshot has no 52-week range or average volume; the provider quote does.
        fmp = fmp or {}
        rows = _quote_detail_rows(
            base, snap.get("open"), early.close if early else snap.get("previous_close"), snap.get("low"), snap.get("high"),
            fmp.get("yearLow"), fmp.get("yearHigh"), snap.get("volume"), fmp.get("avgVolume"),
        )
    else:
        price_line = _provider_price_line(fmp, cur)
        if price_line:
            out += [price_line, ""]
        rows = _quote_detail_rows(
            base, fmp.get("open"), fmp.get("previousClose"), fmp.get("dayLow"), fmp.get("dayHigh"),
            fmp.get("yearLow"), fmp.get("yearHigh"), fmp.get("volume"), fmp.get("avgVolume"),
        )
    if rows:
        out += kv_table(rows) + [""]
    return out
