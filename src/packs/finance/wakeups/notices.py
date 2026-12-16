"""What a price or an order wakeup's notice says: its part of the WakeNotice
the reader is shown, and its line in a ``<wakeup>`` block.

The base (``services/wakeups/message.py``) builds the notice and the label
prefix; this module fills in the price or the order, and reads the last
price a lapse reminder quotes.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Mapping, Optional, Union, get_args

from market_protocol import InstrumentRef

from src.packs.finance.wakeups.describe import price_phrase, venue_zone
from src.server.services.brokerage_capabilities import OrderAction
from src.server.services.brokerage_orders import adapter_for
from src.server.services.brokerage_orders.models import OrderOutcomeKey
from src.server.services.brokerage_orders.view import order_price, order_view, plain
from src.server.services.market_targets.listing import (
    PCT_FROM_TOOL,
    listing_ref,
    shown_symbol,
)
from src.tools.market_data.display import price_text
from src.tools.market_data.quote_format import current_price
from src.server.pack_api.clock import clock, when, zone_of
from src.server.pack_api.wakeup_firing import quoted_line
from src.server.pack_api.wakeup_rows import as_datetime, as_float
from src.tools.wakeups.wording import (
    BUILD_WAKE_LINES,
    EDIT_SHOWS_AS_CANCEL,
    WAKE_LINES,
    WATCHED_WAKE_LINES,
)

if TYPE_CHECKING:
    from src.server.pack_api.wakeup_firing import WakeNotice

logger = logging.getLogger(__name__)

_LOG = "[Wakeups]"

_OUTCOME_LINE = {outcome: f"order_{outcome}" for outcome in get_args(OrderOutcomeKey)}
# The ends an edit at a brokerage that edits by cancel and re-place reads as.
_CANCEL_OUTCOMES = frozenset({"cancelled", "partial_cancelled"})

Quote = Union[float, Mapping[str, Any], None]

_REASON_CHARS = 200


def _iso(at: Optional[datetime]) -> Optional[str]:
    return at.isoformat() if at else None


@dataclass(frozen=True)
class PriceNotice:
    symbol: Optional[str]
    kind: Optional[str]
    value: Optional[float]
    pct_from: Optional[str]  # the tool's vocabulary, which the thread API speaks
    armed_price: Optional[float]
    fired_price: Optional[float]
    expires_at: Optional[datetime]
    #: The listing, which prices and venue times read on. Not sent.
    ref: Optional[InstrumentRef] = field(default=None, compare=False)

    @property
    def timezone(self) -> Optional[str]:
        # A price's times read on its venue's clock (the kind's ``zone``),
        # and the notice sends only the zone its row names.
        return None

    def to_json(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "kind": self.kind,
            "value": self.value,
            "pct_from": self.pct_from,
            "armed_price": self.armed_price,
            "fired_price": self.fired_price,
            "expires_at": _iso(self.expires_at),
        }


@dataclass(frozen=True)
class OrderNotice:
    vendor_order_id: Optional[str]
    #: With the mode, since a fill is where money is at stake in the sentence.
    summary: Optional[str]
    outcome: Optional[str]
    filled_qty: Optional[float]
    qty: Optional[float]
    avg_fill_price: Optional[float]
    currency: Optional[str]
    reason: Optional[str]
    #: The average fill as the line prints it, at the order's own places. Not sent.
    avg_fill: str
    #: Placed elsewhere and only watched here, so not worded as the agent's own.
    watched: bool = False
    continuing: bool = False
    #: The brokerage, when its own edits read back as a cancel. Not sent.
    edits_by_replace_at: Optional[str] = None
    #: The clock the order trades on, which a row with no zone reads on. Not sent.
    timezone: Optional[str] = None

    def to_json(self) -> dict[str, Any]:
        return {
            "vendor_order_id": self.vendor_order_id,
            "summary": self.summary,
            "outcome": self.outcome,
            "filled_qty": self.filled_qty,
            "qty": self.qty,
            "avg_fill_price": self.avg_fill_price,
            "currency": self.currency,
            "reason": self.reason,
            "watched": self.watched,
        }


def price_notice(row: Mapping[str, Any], notice: str) -> PriceNotice:
    return PriceNotice(
        symbol=shown_symbol(row),
        kind=row.get("price_kind"),
        value=as_float(row.get("price_value")),
        pct_from=PCT_FROM_TOOL.get(row.get("pct_from") or ""),
        armed_price=as_float(row.get("armed_price")),
        fired_price=as_float(row.get("fired_price")),
        expires_at=as_datetime(row.get("expires_at")),
        ref=listing_ref(row),
    )


def order_notice(row: Mapping[str, Any], notice: str) -> OrderNotice:
    """An order's row carries the order it watches as ``attempt``, as every
    read of the table returns it."""
    view = order_view(row.get("attempt"))
    outcome = row.get("order_outcome") or {}
    # The brokerage's own words, of any length and content.
    reason = outcome.get("reason")
    avg_fill_price = as_float(outcome.get("avg_fill_price"))
    attempt = row.get("attempt") or {}
    adapter = adapter_for(str(attempt.get("vendor") or ""))
    return OrderNotice(
        vendor_order_id=row.get("vendor_order_id"),
        summary=(view.summary_live or view.summary) if view else None,
        outcome=outcome.get("outcome"),
        filled_qty=as_float(outcome.get("filled_qty")),
        qty=as_float(outcome.get("qty")),
        avg_fill_price=avg_fill_price,
        currency=view.currency if view else None,
        reason=quoted_line(reason, _REASON_CHARS) or None if isinstance(reason, str) else None,
        avg_fill=order_price(view.order if view else None, avg_fill_price),
        watched=attempt.get("action") == OrderAction.WATCH,
        continuing=row.get("status") == "armed" and outcome.get("outcome") == "partial",
        edits_by_replace_at=(
            adapter.vendor if adapter is not None and adapter.edits_by_replace else None
        ),
        # A lapse reads on the clock the order trades on.
        timezone=view.timezone if view else None,
    )


def _templates() -> dict[str, str]:
    return {**WAKE_LINES, **BUILD_WAKE_LINES}


def price_line(notice: WakeNotice, last_price: Optional[float], user_tz: str) -> str:
    """A price notice's line. Its times print on the venue's clock, so a user
    elsewhere reads the hour the market keeps."""
    price = notice.detail
    assert isinstance(price, PriceNotice)  # every price row builds one
    templates = _templates()
    created = notice.set_at
    now = datetime.now(timezone.utc)
    ref = price.ref
    armed = price.armed_price if price.pct_from == "now" else None
    fields = {
        "symbol": price.symbol,
        "phrase": price_phrase(price.kind, price.value, armed, ref),
    }
    if notice.notice == "lapse":
        expires = price.expires_at
        anchor = notice.fired_at  # the claim of the reminder
        zone = venue_zone(ref, expires or anchor or now)
        if expires is None:
            expires_at = "soon"
        else:
            expires_at = clock(expires, zone, anchor) if anchor else when(expires, zone)
        if last_price is None:
            return templates["price_expiring_unpriced"].format(expires_at=expires_at, **fields)
        return templates["price_expiring"].format(
            expires_at=expires_at, last=price_text(last_price, ref), **fields
        )
    fired_at = notice.fired_at or now
    zone = venue_zone(ref, fired_at)
    fire_time = clock(fired_at, zone, fired_at)
    return templates["price_hit"].format(
        price=price_text(price.fired_price, ref),
        fire_time=fire_time,
        set_time=clock(created, zone, fired_at) if created else fire_time,
        **fields,
    )


def order_line(notice: WakeNotice, prefetched: Any, user_tz: str) -> str:
    order = notice.detail
    assert isinstance(order, OrderNotice)  # every order row builds one
    zone = zone_of(notice.timezone, user_tz)
    fired_at = notice.fired_at or datetime.now(timezone.utc)
    # A fill says how much filled: an order for an amount of money has no
    # quantity of its own to show.
    qty = order.filled_qty if order.outcome == "filled" and order.filled_qty else order.qty
    key = _OUTCOME_LINE.get(order.outcome or "", "order_filled")
    line = (WATCHED_WAKE_LINES.get(key) if order.watched else None) or _templates()[key]
    if order.continuing and order.outcome == "partial":
        line = ("Your order partly filled: {order} (order {order_id}), {filled} of {qty} at an average {avg} so far. "
                "The same wakeup follows the rest.")
    if order.avg_fill_price is None:
        line = line.replace(" at an average {avg}", "")
    text = line.format(
        order=order.summary or f"order {order.vendor_order_id}",
        order_id=order.vendor_order_id or "ID unavailable",
        qty=plain(qty) if qty is not None else "?",
        filled=plain(order.filled_qty) if order.filled_qty is not None else "?",
        avg=order.avg_fill,
        reason=order.reason or "no reason given",
        fire_time=clock(fired_at, zone, fired_at),
    )
    if order.edits_by_replace_at and order.outcome in _CANCEL_OUTCOMES:
        text += EDIT_SHOWS_AS_CANCEL.format(brokerage=order.edits_by_replace_at)
    return text


def quote_price(quote: Quote) -> Optional[float]:
    """The latest price in ``quote``, a number or a quote row."""
    if isinstance(quote, (int, float)):
        return float(quote)
    if isinstance(quote, Mapping):
        try:
            return current_price(dict(quote))
        except Exception:
            return None
    return None


async def last_quote(
    listing: Mapping[str, Any], user_id: str, *, timeout: float
) -> Optional[dict]:
    """The latest quote for a stored row's listing (a target, a price
    wakeup), if it comes within ``timeout``; a lapse notice is worth more on
    time than with a price."""
    from src.server.services.cache.quote_cache_service import QuoteCacheService

    ref = listing_ref(listing)
    if ref is None:
        return None
    try:
        rows = await asyncio.wait_for(
            QuoteCacheService.get_instance().get_quotes([ref], user_id),
            timeout=timeout,
        )
    except Exception:
        logger.debug(f"{_LOG} quote for {listing.get('symbol')} unavailable", exc_info=True)
        return None
    return rows[0][1] if rows else None


async def lapse_price(
    row: Mapping[str, Any], notice: str, user_id: str, *, timeout: float
) -> Optional[float]:
    """The last price a lapse reminder quotes; None for any other notice, or
    when none comes in time, since the reminder is worth more on time."""
    if notice != "lapse":
        return None
    try:
        quote = await asyncio.wait_for(
            last_quote(row, user_id, timeout=timeout), timeout=timeout + 1.0
        )
        return quote_price(quote)
    except Exception:
        logger.debug(f"{_LOG} last price unavailable", exc_info=True)
        return None
