"""Charge what the relay metered to the thread its call ran for.

The relay records paid vendor calls in ``metered_vendor_calls``
(``services/egress/metering.py``) and charges each as it settles, on a usage
row of its own on the thread the call's command ran for, in the transaction
that settles it. A call with no thread known, and a hold no settle ever
reached, is charged when one of the user's turns next starts, to a live
thread of the workspace the call ran in, else to that turn's thread; the
periodic sweep (``services/paid_call_sweep.py``) charges what no turn comes
for, on the user's most recently active thread. Each row stores its price in
our credits: its units at the per-unit price in the web manifest's
``auxiliary_tools``, times the rate the platform returned when the call was
admitted, and a usage row carries exactly the sum of its rows' prices.

These rows are billed the way between-turn work is: a turn's credit gate does
not count them, and the agent sees them only on the command's result, or on
its end notice when it was handed off.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Iterable
from decimal import Decimal
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from src.server.services.egress.metering import Meter

logger = logging.getLogger(__name__)

#: The ``between_turns`` marker of a paid-call usage row.
PAID_DATA_CALLS = "paid_data_calls"

# The relay settles a call after its last byte went out, so a command that
# read the reply can return first. Settling is a few writes; past this a
# call is still running (a process the command left behind) and is charged
# when it ends, unlisted.
_SETTLE_WAIT_S = 3.0
_SETTLE_POLL_S = 0.2


def _per_unit(name: str) -> float:
    from src.server.services.infrastructure_costs import INFRASTRUCTURE_PRICING

    return float((INFRASTRUCTURE_PRICING.get(name) or {}).get("credits_per_use") or 0)


def _meter(vendor: str) -> Meter | None:
    # Imported here: the platform accounts' meters import the module that
    # imports this one.
    from src.server.services.egress.platform_accounts import meter_for_vendor

    return meter_for_vendor(vendor)


def user_credits(meter: Meter, vendor_credits: float) -> float:
    """What ``vendor_credits`` of ``meter``'s vendor costs the user in our
    credits, before the rate the platform returns."""
    return math.ceil(vendor_credits) * _per_unit(meter.tracking)


def unit_prices() -> dict[str, float]:
    """Each metered vendor's unit in our credits, by the ``vendor`` its rows
    carry, leaving out a vendor with no price above 0: what prices a row
    stored before rows carried their credits, so a row of a vendor with no
    price stays unpriced, and owed, rather than charged nothing."""
    from src.server.services.egress.platform_accounts import meters

    prices = {m.vendor: _per_unit(m.tracking) for m in meters()}
    return {vendor: price for vendor, price in prices.items() if price > 0}


def _credits(value: Any) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


def _by_service(rows: Iterable[dict[str, Any]]) -> dict[str, tuple[int, Decimal]]:
    """Tracking name -> (whole vendor units, credits) of ``rows``, each call
    rounded up as it was charged and priced at the credits its row stores.

    Raises for a row no meter claims or no price reached, which a take
    leaves owed and a settle always prices: skipped, it would be stamped
    collected with no usage row, lost for good, while raising rolls the
    charge back and leaves it owed."""
    out: dict[str, tuple[int, Decimal]] = {}
    for row in rows:
        meter = _meter(row["vendor"])
        if meter is None:
            raise RuntimeError(f"no meter prices vendor {row['vendor']!r}; its calls stay owed")
        if row.get("credits") is None:
            raise RuntimeError(
                f"a {row['vendor']} call (row {row.get('id')}) has no price; it stays owed"
            )
        units, credits = out.get(meter.tracking, (0, Decimal(0)))
        out[meter.tracking] = (
            units + math.ceil(row["vendor_credits"]),
            credits + _credits(row["credits"]),
        )
    return out


#: What a page's paid calls carry as their ``call_id``. The colon keeps it out
#: of the alphabet a command's id is held to, so no sandbox can send one.
PAGE_TAG_PREFIX = "page:"


async def _charge(conn: Any, user_id: str, thread_id: str, workspace_id: str, rows: list) -> None:
    """Write the usage rows charging ``rows`` to a thread, on ``conn``: one
    per vendor, so a row's credits are one service's and a reader sums them
    by service without splitting a row. Its credits are exactly the sum of
    its calls' stored credits; the unit count rides along for display.

    What a page spent is on rows of its own, marked ``by_page``: a usage row
    needs a thread, but the thread's own totals leave those out."""
    from src.server.services.persistence.usage import persist_between_turns

    def by_page(row: dict[str, Any]) -> bool:
        return (row.get("call_id") or "").startswith(PAGE_TAG_PREFIX)

    charges = [
        (name, units, credits, paged)
        for paged in (False, True)
        if (taken := [row for row in rows if by_page(row) is paged])
        for name, (units, credits) in _by_service(taken).items()
    ]
    for name, units, credits, paged in charges:
        if units > 0:
            await persist_between_turns(
                thread_id=thread_id,
                workspace_id=workspace_id,
                user_id=user_id,
                verb=PAID_DATA_CALLS,
                tool_usage={name: units},
                infrastructure_credits=credits,
                by_page=paged,
                conn=conn,
            )


async def settle_call(
    user_id: str,
    hold_id: int,
    *,
    credits: float | None,
    job_ref: str | None,
    price: float | None,
    page_limit: float | None = None,
) -> None:
    """Settle a paid call and charge it to its thread in one transaction, at
    ``price`` per vendor unit times the rate its hold stored, a page's never
    past its ``page_limit``. Raises on
    failure, which leaves the hold to be taken as stale."""
    from src.server.database.metered_vendor_calls import settle, stamp_collected
    from src.server.database.pool import get_db_connection

    async with get_db_connection() as conn, conn.transaction():
        row = await settle(
            conn, hold_id, credits=credits, job_ref=job_ref, price=price, page_limit=page_limit
        )
        if row is not None and row["thread_workspace_id"]:
            await _charge(conn, user_id, row["thread_id"], row["thread_workspace_id"], [row])
            await stamp_collected(conn, [row["id"]])


async def charge_owed(
    user_id: str, thread_id: str, workspace_id: str, *, skip_locked: bool = False
) -> int:
    """Charge what ``user_id`` spent that no settle charged, in one
    transaction: a stale hold on its own thread, and a call whose thread is
    unknown or gone on the most recently active thread of the workspace it
    ran in, else on ``thread_id``. Run as a turn starts (the starting
    thread), and by the periodic sweep (the user's most recently active
    thread, ``skip_locked`` so it never waits on live work). The agent is not
    told: the turn did not make these calls.

    Run whenever anything is owed, not only while a server is metered, so
    calls made before an operator removed the server are still charged; a
    call with nothing owed pays one indexed probe. Returns how many calls it
    charged; a failure is logged and rolled back, the rows left owed. A call
    no meter claims or with no price is left owed and logged
    (``take_owed``), and never stops the rest being charged.
    """
    from src.server.database.metered_vendor_calls import (
        has_owed,
        stamp_collected,
        take_owed,
    )
    from src.server.database.pool import get_db_connection
    from src.server.services.egress.metering import STALE_HOLD_S
    from src.server.services.egress.platform_accounts import meters

    try:
        if not await has_owed(user_id, stale_after_s=STALE_HOLD_S):
            return 0
        async with get_db_connection() as conn, conn.transaction():
            rows = await take_owed(
                conn,
                user_id,
                stale_after_s=STALE_HOLD_S,
                vendors={m.vendor for m in meters()},
                legacy_prices=unit_prices(),
                skip_locked=skip_locked,
            )
            by_thread: dict[tuple[str, str], list[dict[str, Any]]] = {}
            for row in rows:
                if row["thread_workspace_id"]:
                    key = (row["thread_id"], row["thread_workspace_id"])
                elif row.get("workspace_thread_id"):
                    key = (row["workspace_thread_id"], row["workspace_id"])
                else:
                    key = (thread_id, workspace_id)
                by_thread.setdefault(key, []).append(row)
            for (thread, workspace), taken in by_thread.items():
                await _charge(conn, user_id, thread, workspace, taken)
            await stamp_collected(conn, [row["id"] for row in rows])
    except Exception:  # noqa: BLE001 - rolled back, the rows stay owed
        logger.exception("[metered_charges] could not charge what %s owes", user_id)
        return 0
    if rows:
        logger.info(
            "[metered_charges] charged %d owed call(s) user_id=%s: %s",
            len(rows),
            user_id,
            {name: units for name, (units, _) in _by_service(rows).items()},
        )
    return len(rows)


async def command_charges(user_id: str, call_id: str) -> str:
    """The line ``user_id``'s command's result carries naming what its paid
    calls cost, or "" when there were none. A plain read: each call was
    charged as it settled. Calls still held are waited for briefly (see
    ``_SETTLE_WAIT_S``).
    """
    from src.server.database.metered_vendor_calls import calls_of

    deadline = time.monotonic() + _SETTLE_WAIT_S
    try:
        while True:
            rows = await calls_of(user_id, call_id)
            if not any(r["status"] == "held" for r in rows) or time.monotonic() >= deadline:
                break
            await asyncio.sleep(_SETTLE_POLL_S)
    except Exception:  # noqa: BLE001 - the line is a report; the charge stands
        logger.warning("[metered_charges] could not read the calls of %s", call_id, exc_info=True)
        return ""
    charged_rows = [r for r in rows if r["status"] != "held"]
    totals: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in charged_rows:
        totals.setdefault((row["vendor"], row["tool"]), []).append(row)
    parts: list[str] = []
    charged = 0.0
    for (vendor, tool), taken in sorted(totals.items()):
        meter = _meter(vendor)
        units = sum(math.ceil(r["vendor_credits"]) for r in taken)
        if meter is None or units <= 0:
            continue
        # What each row stores, which carries its rate. A row from before
        # rows stored it (a command that ran across the deploy) was charged
        # at its units' price.
        charged += sum(
            float(r["credits"])
            if r.get("credits") is not None
            else math.ceil(r["vendor_credits"]) * _per_unit(meter.tracking)
            for r in taken
        )
        parts.append(f"{tool} x{len(taken)} = {units:g} {meter.unit}")
    if not parts:
        return ""
    return (
        f"Paid data calls in this run: {'; '.join(parts)} "
        f"({round(charged, 6):g} credits charged)."
    )
