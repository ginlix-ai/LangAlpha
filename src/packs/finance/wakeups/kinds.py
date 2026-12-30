"""What finance's kinds of wakeup bring to the generic wakeup code
(``src.tools.wakeups.kinds``).

The server builds these for finance whether or not it runs, since a price or
an order row it left behind still lists and cancels, so this module imports
only base modules at its top and finance's own code inside each function.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, List

from src.server.pack_api.wakeup_kinds import SetCall, SetEntry, WakeupKind

if TYPE_CHECKING:
    from src.server.pack_api.wakeup_firing import WakeNotice
    from src.server.pack_api.wakeup_listing import CancelOutcome, WakeupOut

# The sweeper's logger: these lines are its pass's, so its filters and error
# grouping keep matching them.
logger = logging.getLogger("src.server.services.wakeups.sweep")

_LOG = "[WakeupSweeper]"
_LAPSE_BATCH = 50


def _price_in_dollars(row: dict[str, Any]) -> dict[str, Any]:
    from src.packs.finance.wakeups.units import in_dollars

    return in_dollars(row)


async def price_changed(thread_id: str) -> None:
    """The price monitors re-read the thread's watched prices: one hint for
    its price wakeups and its old price targets alike. One function, so a
    change to both kinds of row is still one hint."""
    from src.server.services.market_targets.changes import targets_changed

    await targets_changed(thread_id)


async def _claim_lapses() -> Mapping[str, int]:
    """Claim every price wakeup's lapse reminder that has come due, a batch
    at a time. What was claimed before a failure still counts, since its
    notices are enqueued and the drainer should hear of them."""
    from src.packs.finance.wakeups import fire as fire_db

    claimed_total = 0
    try:
        while True:
            claimed = await fire_db.claim_due_lapses(limit=_LAPSE_BATCH)
            claimed_total += len(claimed)
            if len(claimed) < _LAPSE_BATCH:
                break
    except Exception:
        logger.error(f"{_LOG} lapse reminders failed", exc_info=True)
    return {"lapses": claimed_total}


async def _order_backstop() -> Mapping[str, int]:
    """The backstop for a fire the reconciler's own write could not make: a
    wakeup set while its observation committed, or a fire its savepoint
    lost."""
    from src.packs.finance.wakeups import fire as fire_db

    try:
        return {"orders": len(await fire_db.fire_order_wakeups())}
    except Exception:
        logger.error(f"{_LOG} order wakeups failed", exc_info=True)
        return {"orders": 0}


def _check_price(value: Any, **entry: Any) -> Any:
    from src.tools.wakeups.price import check_price

    return check_price(value, **entry)


def _check_order(value: Any, **entry: Any) -> Any:
    from src.tools.wakeups.orders import check_order

    return check_order(value, **entry)


async def _resolve_prices(entries: Sequence[SetEntry], call: SetCall) -> None:
    from src.packs.finance.wakeups.setting import resolve_prices

    await resolve_prices(entries, call)


async def _resolve_orders(entries: Sequence[SetEntry], call: SetCall) -> None:
    from src.packs.finance.wakeups.setting import resolve_orders

    await resolve_orders(entries, call)


async def _price_readings(
    rows: Iterable[Mapping[str, Any]],
    user_id: Any,
    now: datetime,
    *,
    within: float | None,
    lines_only: bool = False,
) -> Mapping[str, Any]:
    """The price the monitor reads and the level it fires at, per wakeup. A
    level's line shows neither, so ``lines_only`` reads only % moves."""
    from src.server.services.wakeups.price_reading import price_readings
    from src.tools.wakeups.price import PCT_KINDS

    if lines_only:
        rows = [r for r in rows if r.get("price_kind") in PCT_KINDS]
    return await price_readings(rows, user_id, now, within=within)


def _price_out(row: Mapping[str, Any], reading: Any) -> Mapping[str, Any]:
    from src.packs.finance.wakeups.listing import price_out

    return price_out(row, reading)


def _order_out(row: Mapping[str, Any], reading: Any) -> Mapping[str, Any]:
    from src.packs.finance.wakeups.listing import order_out

    return order_out(row, reading)


def _price_notice(row: Mapping[str, Any], notice: str) -> Any:
    from src.packs.finance.wakeups.notices import price_notice

    return price_notice(row, notice)


def _order_notice(row: Mapping[str, Any], notice: str) -> Any:
    from src.packs.finance.wakeups.notices import order_notice

    return order_notice(row, notice)


async def _lapse_price(row: Mapping[str, Any], notice: str, user_id: str, *, timeout: float) -> Any:
    from src.packs.finance.wakeups.notices import lapse_price

    return await lapse_price(row, notice, user_id, timeout=timeout)


def _price_line(wake: WakeNotice, prefetched: Any, user_tz: str) -> str:
    from src.packs.finance.wakeups.notices import price_line

    return price_line(wake, prefetched, user_tz)


def _order_line(wake: WakeNotice, prefetched: Any, user_tz: str) -> str:
    from src.packs.finance.wakeups.notices import order_line

    return order_line(wake, prefetched, user_tz)


def _price_body(row: Mapping[str, Any], now: datetime, user_tz: str, reading: Any) -> str:
    from src.packs.finance.wakeups.describe import price_body

    return price_body(row, now, user_tz, reading)


def _order_body(row: Mapping[str, Any], now: datetime, user_tz: str, reading: Any) -> str:
    from src.packs.finance.wakeups.describe import order_body

    return order_body(row, now, user_tz, reading)


def _price_what(row: Mapping[str, Any], user_tz: str, parens: bool) -> str:
    from src.packs.finance.wakeups.describe import price_what

    return price_what(row, user_tz, parens)


def _order_what(row: Mapping[str, Any], user_tz: str, parens: bool) -> str:
    from src.packs.finance.wakeups.describe import order_what

    return order_what(row, user_tz, parens)


def _price_zone(row: Mapping[str, Any], at: datetime) -> Any:
    from src.packs.finance.wakeups.describe import price_zone

    return price_zone(row, at)


def _price_fired(row: Mapping[str, Any]) -> str:
    from src.packs.finance.wakeups.describe import price_fired

    return price_fired(row)


def attempt_column(w: str) -> str:
    """The order attempt the wakeup ``w`` watches, as JSON, aliased
    ``attempt``: every reader of an order wakeup describes the order it
    watches."""
    return (
        "(SELECT jsonb_build_object("
        "'attempt_id', a.attempt_id, 'vendor', a.vendor, 'mode', a.mode, 'action', a.action,"
        " 'server', a.server, 'tool', a.tool, 'order_json', a.order_json,"
        " 'status', a.status, 'vendor_order_id', a.vendor_order_id,"
        " 'filled_qty', a.filled_qty, 'avg_fill_price', a.avg_fill_price)"
        f" FROM order_attempts a WHERE a.attempt_id = {w}.attempt_id) AS attempt"
    )


class _PriceTargets:
    """The price targets from before wakeups, served as price wakeups until
    the last of them drains."""

    async def list(self, thread_id: str, now: datetime) -> List[WakeupOut]:
        from src.packs.finance.wakeups.listing import list_targets

        return await list_targets(thread_id, now)

    async def cancel(self, thread_id: str, row_id: str | None) -> List[CancelOutcome]:
        from src.packs.finance.wakeups.listing import cancel_targets

        return await cancel_targets(thread_id, row_id)

    async def cancel_workspace(self, workspace_id: str) -> List[str]:
        from src.packs.finance.wakeups.listing import cancel_workspace_targets

        return await cancel_workspace_targets(workspace_id)


def handlers() -> Mapping[str, WakeupKind]:
    return {
        # The price monitor fires a price wakeup; the sweep reminds the agent
        # before one lapses, and one past its window has lapsed.
        "price": WakeupKind(
            check=_check_price,
            resolve=_resolve_prices,
            changed=price_changed,
            sweep=_claim_lapses,
            readings=_price_readings,
            out=_price_out,
            expired_state="lapsed",
            legacy=_PriceTargets(),
            notice=_price_notice,
            # A lapse reminder quotes the last price when it comes in time.
            prefetch=_lapse_price,
            wake_line=_price_line,
            body=_price_body,
            what=_price_what,
            # A price's times read on its venue's clock.
            zone=_price_zone,
            fired_detail=_price_fired,
            read_row=_price_in_dollars,
        ),
        # The order reconciler fires an order wakeup; the sweep catches what
        # it could not.
        "order": WakeupKind(
            check=_check_order,
            resolve=_resolve_orders,
            sweep=_order_backstop,
            out=_order_out,
            notice=_order_notice,
            wake_line=_order_line,
            body=_order_body,
            what=_order_what,
            read_column=attempt_column,
        ),
    }
