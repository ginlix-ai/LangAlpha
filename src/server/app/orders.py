"""Orders API: the user's order attempts, across every thread and vendor.

Read-only on purpose. Nothing here decides, consumes or settles an attempt:
those transitions belong to the governance middleware and the relay, which
guard them against the row. This router only projects what the ledger already
holds, user-scoped, so an attempt id learned from somewhere else still answers
404 to anyone but its owner.

Endpoints (user-scoped):
- GET /api/v1/orders
- GET /api/v1/orders/facets
- GET /api/v1/orders/{attempt_id}
"""

from __future__ import annotations

import logging
from uuid import UUID

from fastapi import APIRouter, HTTPException

from src.packs.finance.database import order_history
from src.server.models.orders import (
    OrderAttempt,
    OrderAttemptList,
    OrderFacets,
    attempt_row_to_response,
)
from src.server.services.orders.freshness import stale_reasons
from src.server.utils.api import CurrentUserId, handle_api_exceptions

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/orders", tags=["Orders"])


@router.get("")
@handle_api_exceptions("list orders", logger)
async def list_orders(
    user_id: CurrentUserId,
    vendor: str | None = None,
    mode: str | None = None,
    state: order_history.OrderState | None = None,
    asset_class: str | None = None,
    cursor: str | None = None,
    limit: int = order_history.PAGE_SIZE,
) -> OrderAttemptList:
    """One page of the user's orders: those that can still move, then the rest,
    each newest first. A cancel, replace or confirm the broker took is under the
    order it acted on, in ``amendments``, and has no row of its own.
    """
    # The page bound and the cursor are the ledger's: it clamps the size its
    # index was built for, and it refuses an unreadable token rather than
    # quietly restarting at page one, which would page a caller in a circle.
    try:
        rows, next_cursor = await order_history.list_orders(
            user_id,
            vendor=vendor or None,
            mode=mode or None,
            state=state,
            asset_class=asset_class or None,
            cursor=cursor or None,
            limit=limit,
        )
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid cursor")
    stale = await stale_reasons(user_id, rows)
    return OrderAttemptList(
        items=[
            attempt_row_to_response(row, stale_reason=stale.get(row["attempt_id"]))
            for row in rows
        ],
        next_cursor=next_cursor,
    )


@router.get("/facets")
@handle_api_exceptions("read order facets", logger)
async def get_order_facets(user_id: CurrentUserId) -> OrderFacets:
    """What each filter of the list has to offer, across the whole ledger."""
    return OrderFacets(**await order_history.order_facets(user_id))


@router.get("/{attempt_id}")
@handle_api_exceptions("get order", logger)
async def get_order(attempt_id: str, user_id: CurrentUserId) -> OrderAttempt:
    """One attempt. Another user's row is 404, not 403: the id is the secret."""
    try:
        UUID(attempt_id)
    except ValueError:
        raise HTTPException(status_code=404, detail="Order not found")
    row = await order_history.get_order(user_id, attempt_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Order not found")
    stale = await stale_reasons(user_id, [row])
    return attempt_row_to_response(row, stale_reason=stale.get(row["attempt_id"]))
