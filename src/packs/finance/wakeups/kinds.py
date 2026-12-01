"""What finance's kinds of wakeup bring to the generic wakeup code
(``src.tools.wakeups.kinds``).

The server builds these for finance whether or not it runs, since a price or
an order row it left behind still lists and cancels, so this module imports
only base modules at its top and finance's own code inside each function.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import TYPE_CHECKING, Any, List

from src.tools.wakeups.kinds import WakeupKind

if TYPE_CHECKING:
    from src.server.database.wakeups.cancel import CancelOutcome
    from src.server.models.wakeup import WakeupOut

logger = logging.getLogger(__name__)

_LOG = "[WakeupSweeper]"
_LAPSE_BATCH = 50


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


async def _price_readings(
    rows: Iterable[Mapping[str, Any]], user_id: Any, now: datetime, *, within: float | None
) -> Mapping[str, Any]:
    """The price the monitor reads and the level it fires at, per wakeup."""
    from src.server.services.wakeups.price_reading import price_readings

    return await price_readings(rows, user_id, now, within=within)


def _price_out(row: Mapping[str, Any], reading: Any) -> Mapping[str, Any]:
    from src.packs.finance.wakeups.listing import price_out

    return price_out(row, reading)


def _order_out(row: Mapping[str, Any], reading: Any) -> Mapping[str, Any]:
    from src.packs.finance.wakeups.listing import order_out

    return order_out(row, reading)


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
            changed=price_changed,
            sweep=_claim_lapses,
            readings=_price_readings,
            out=_price_out,
            expired_state="lapsed",
            legacy=_PriceTargets(),
        ),
        # The order reconciler fires an order wakeup; the sweep catches what
        # it could not.
        "order": WakeupKind(sweep=_order_backstop, out=_order_out),
    }
