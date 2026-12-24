"""Finance's wakeups in the thread listing's shape: a price wakeup's level and
the price beside it, an order wakeup's order, and the price targets from
before wakeups, which the panel lists beside them and is the only place left
to cancel."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional

from src.packs.finance.database import market_targets as targets_db
from src.server.models.wakeup import WakeupOrderOut, WakeupPriceOut
from src.server.pack_api.wakeup_listing import ENDED_WINDOW, CancelOutcome, WakeupOut
from src.server.pack_api.wakeup_rows import as_float
from src.server.services.brokerage_orders.view import order_view
from src.server.services.market_targets.listing import PCT_FROM_TOOL, shown_symbol
from src.server.services.wakeups.price_reading import PriceReading

# The listing's logger: this line is its read's, so its filters and error
# grouping keep matching it.
logger = logging.getLogger("src.server.services.wakeups.listing")


def price_out(row: Mapping[str, Any], reading: Optional[PriceReading]) -> Dict[str, Any]:
    """A price wakeup's level, and the price last read beside it; a row with
    no reading reads as one with no price."""
    reading = reading or PriceReading()
    return {
        "price": WakeupPriceOut(
            symbol=shown_symbol(row),
            kind=row["price_kind"],
            value=row["price_value"],
            pct_from=PCT_FROM_TOOL.get(row.get("pct_from")),
            armed_price=row.get("armed_price"),
            fired_price=row.get("fired_price"),
            last=reading.last,
            # Only beside the price read, as ``WakeupPriceOut`` states:
            # neither when none was.
            level=reading.level if reading.last is not None else None,
        )
    }


def order_out(row: Mapping[str, Any], reading: Any = None) -> Dict[str, Any]:
    attempt = row.get("attempt") or None
    view = order_view(attempt)
    # Once fired, the order as it stood at the fire, which is what the agent
    # was told; before, as it stands.
    if row.get("order_outcome") and row.get("status") != "armed":
        source = row["order_outcome"]
        qty = source.get("qty")
    else:
        source = attempt or {}
        qty = (source.get("order_json") or {}).get("qty")
    order_id = row.get("vendor_order_id") or (attempt or {}).get("vendor_order_id")
    return {
        "order": WakeupOrderOut(
            vendor_order_id=order_id or "",
            summary=view.summary if view else order_id or "Order",
            outcome=source.get("outcome"),
            filled_qty=as_float(source.get("filled_qty")),
            qty=as_float(qty),
            avg_fill_price=as_float(source.get("avg_fill_price")),
            currency=view.currency if view else None,
        )
    }


def legacy_target_out(row: Dict[str, Any], now: datetime) -> WakeupOut:
    """A price target from before wakeups, as a price wakeup: it still fires
    or lapses on its own, and the panel is the only place left to cancel it."""
    status = row["status"]
    if status == "armed" and row["expires_at"] <= now:
        status = "expired"
    return WakeupOut(
        wakeup_id=str(row["target_id"]),
        kind="price",
        state="lapsed" if status == "expired" else status,
        fires_done=1 if status == "fired" else 0,
        fires_total=1,
        ends_at=row["expires_at"],
        expires_at=row["expires_at"],
        fired_at=row.get("fired_at"),
        price=WakeupPriceOut(
            symbol=shown_symbol(row),
            kind=row["kind"],
            value=row["value"],
            pct_from=PCT_FROM_TOOL.get(row.get("pct_from")),
            armed_price=row.get("armed_price"),
            fired_price=row.get("fired_price"),
        ),
        cancellable=status == "armed",
        legacy=True,
        created_at=row["created_at"],
    )


async def _legacy_targets(thread_id: str) -> List[Dict[str, Any]]:
    try:
        return await targets_db.list_thread_targets(
            thread_id, recent_seconds=int(ENDED_WINDOW.total_seconds())
        )
    except Exception:
        # Old targets drain within a day and a half; losing them for one
        # read must not take the wakeups down with them.
        logger.warning(
            "[Wakeups] listing legacy targets failed thread_id=%s", thread_id, exc_info=True
        )
        return []


async def list_targets(thread_id: str, now: datetime) -> List[WakeupOut]:
    return [legacy_target_out(row, now) for row in await _legacy_targets(thread_id)]


async def cancel_targets(thread_id: str, target_id: Optional[str]) -> List[CancelOutcome]:
    """A legacy outcome carries no row: its table is not the wakeups', and
    nothing reads it back for the agent."""
    rows = await targets_db.cancel_targets(thread_id, target_id=target_id)
    return [
        CancelOutcome(str(r["target_id"]), str(r["target_id"]), "cancelled", None)
        for r in rows
    ]


async def cancel_workspace_targets(workspace_id: str) -> List[str]:
    rows = await targets_db.cancel_workspace_targets(workspace_id)
    return [str(row["conversation_thread_id"]) for row in rows]
