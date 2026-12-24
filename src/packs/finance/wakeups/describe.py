"""What a price or an order wakeup says about itself, in the model's
vocabulary: its part of a set or pending line, its short description, the
clock a price's times read on, and what a fired price adds.

The base (``src.tools.wakeups.describe``) builds each line and asks these
through the kind's handler; a fire's notice (``notices.py``) words its price
with the same phrase. An order's row carries ``attempt``, the order it
watches, as every read of the table returns it while finance runs
(``attempt_column`` in ``kinds.py``).
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping, Optional

from market_protocol import InstrumentRef

from src.server.services.brokerage_orders.view import order_view
from src.server.services.market_targets.listing import listing_ref, shown_symbol
from src.tools.market_data.display import pct_text, price_text, venue_local_time
from src.server.pack_api.clock import Zone, for_user, user_zone_of, when, zone_of
from src.server.pack_api.wakeup_rows import as_datetime, as_float
from src.tools.wakeups.wording import BUILD_PCT_NOW_BASE, BUILD_PRICE_PCT_LINE


def venue_zone(ref: Optional[InstrumentRef], at: datetime) -> Zone:
    """The clock a listing trades on, which a price's times read on."""
    local = venue_local_time(ref, at)
    return (
        local.tzinfo if local is not None and local.tzinfo is not None else timezone.utc
    )  # type: ignore[return-value]


# --------------------------------------------------------------------------
# Price
# --------------------------------------------------------------------------


def price_phrase(
    kind: Any, value: Optional[float], armed_base: Optional[float], ref: Optional[InstrumentRef]
) -> str:
    """``below $198.00`` or ``up 3% from the previous close``, as the agent set it.

    ``armed_base`` is the price a % move measures from when it measures from
    the price at set time: it is named, because a % target set at 200 and
    read back at 215 is otherwise a number with no anchor.
    """
    if kind in ("above", "below"):
        return f"{kind} {price_text(value, ref)}"
    direction = "up" if kind == "pct_up" else "down"
    if armed_base is not None:
        base = BUILD_PCT_NOW_BASE.format(price=price_text(armed_base, ref))
    else:
        base = "the previous close"
    return f"{direction} {pct_text(value)} from {base}"


def _row_phrase(row: Mapping[str, Any], ref: Optional[InstrumentRef]) -> str:
    armed = as_float(row.get("armed_price")) if row.get("pct_from") == "armed" else None
    return price_phrase(row.get("price_kind"), as_float(row.get("price_value")), armed, ref)


def _price_what(row: Mapping[str, Any]) -> str:
    return f"{shown_symbol(row) or row.get('symbol')} {_row_phrase(row, listing_ref(row))}"


def _venue_when(ref: Optional[InstrumentRef], at: datetime, user_zone: Zone) -> str:
    """The time on the venue's clock, with the user's reading when it differs."""
    zone = venue_zone(ref, at)
    text = when(at, zone)
    user = for_user(at, zone, user_zone)
    return f"{text} ({user})" if user else text


def _price_body(
    row: Mapping[str, Any], user_tz: str, last: Optional[float], level: Optional[float]
) -> str:
    ref = listing_ref(row)
    expires = as_datetime(row.get("expires_at"))
    lapses = _venue_when(ref, expires, user_zone_of(user_tz)) if expires else "soon"
    symbol = shown_symbol(row) or row.get("symbol")
    phrase = _row_phrase(row, ref)
    if row.get("price_kind") in ("pct_up", "pct_down") and last and level:
        away = f"{abs(level - last) / last * 100:.2f}".rstrip("0").rstrip(".")
        return BUILD_PRICE_PCT_LINE.format(
            symbol=symbol,
            phrase=phrase,
            last=price_text(last, ref),
            level=price_text(level, ref),
            away=away,
            when=lapses,
        )
    return f"{symbol} {phrase}; lapses {lapses}"


def price_body(row: Mapping[str, Any], now: datetime, user_tz: str, reading: Any) -> str:
    """``reading`` is a % trigger's latest price and the price it fires at
    (``PriceReading``), which turn "up 3%" into a distance the agent can
    sanity-check; None when none was read."""
    last = getattr(reading, "last", None)
    level = getattr(reading, "level", None)
    return _price_body(row, user_tz, last, level)


def price_what(row: Mapping[str, Any], user_tz: str, parens: bool) -> str:
    return _price_what(row)


def price_zone(row: Mapping[str, Any], at: datetime) -> Zone:
    return venue_zone(listing_ref(row), at)


def price_fired(row: Mapping[str, Any]) -> str:
    """The price a fired row traded at, beside when it fired."""
    price = as_float(row.get("fired_price"))
    return f" ({price_text(price, listing_ref(row))})" if price is not None else ""


# --------------------------------------------------------------------------
# Order
# --------------------------------------------------------------------------


def _order_summary(row: Mapping[str, Any]) -> Optional[str]:
    view = order_view(row.get("attempt"))
    return view.summary if view is not None else None


def _order_name(row: Mapping[str, Any]) -> str:
    identifier = row.get("vendor_order_id") or (row.get("attempt") or {}).get("vendor_order_id")
    return f"order {identifier}" if identifier else "order awaiting an ID"


def _order_what(row: Mapping[str, Any]) -> str:
    summary = _order_summary(row)
    text = _order_name(row)
    return f"{text} ({summary})" if summary else text


def order_body(row: Mapping[str, Any], now: datetime, user_tz: str, reading: Any) -> str:
    expires = as_datetime(row.get("expires_at"))
    lapses = when(expires, zone_of(row.get("timezone"), user_tz)) if expires else "soon"
    return f"{_order_what(row)} fills or ends; lapses {lapses} if it does neither"


def order_what(row: Mapping[str, Any], user_tz: str, parens: bool) -> str:
    if parens:
        return _order_what(row)
    summary = _order_summary(row)
    return _order_name(row) + (f", {summary}" if summary else "")
