"""A thread's market watch: its symbols and price targets, and a target's cancel.

Served on the threads' prefix and tag, after the server's own thread routes,
none of which answers these paths.
"""

import logging
from datetime import datetime, timezone
from typing import Literal, Optional
from uuid import UUID

from fastapi import APIRouter
from pydantic import BaseModel, Field

from src.packs.finance.database.market_targets import cancel_targets, list_thread_targets
from src.server.dependencies.principal import ReadUserId
from src.server.models.automation import MarketType
from src.server.services.features import user_feature_enabled
from src.server.services.market_targets.changes import targets_changed
from src.server.services.market_targets.listing import watch_spelling
from src.server.services.shared_workspaces.access import thread_access
from src.server.utils.api import CurrentUserId
from src.packs.finance.watch_list import get_watchlist

# The threads' logger, so these lines are routed and filtered as they were.
logger = logging.getLogger("src.server.app.threads")

router = APIRouter(prefix="/api/v1/threads", tags=["Threads"])


class MarketWatchTarget(BaseModel):
    target_id: str
    symbol: str
    kind: Literal["above", "below", "pct_up", "pct_down"]
    value: float
    # The agent's vocabulary, not storage's: "now" is stored as "armed".
    pct_from: Optional[Literal["previous_close", "now"]] = None
    armed_price: Optional[float] = None
    status: Literal["armed", "fired", "expired", "cancelled"]
    expires_at: datetime
    fired_at: Optional[datetime] = None
    fired_price: Optional[float] = None
    created_at: datetime


class MarketWatchResponse(BaseModel):
    thread_id: str
    symbols: list[str]
    targets: list[MarketWatchTarget] = Field(default_factory=list)


class MarketWatchTargetCancelResponse(BaseModel):
    cancelled: bool


def _target_out(row: dict, now: datetime) -> MarketWatchTarget:
    pct_from = row.get("pct_from")
    status = row["status"]
    if status == "armed" and row["expires_at"] <= now:
        # Lapsed but not yet swept: the price monitor no longer checks it, so
        # showing it armed would offer a cancel for a target already over.
        status = "expired"
    return MarketWatchTarget(
        target_id=str(row["target_id"]),
        # The watch list's spelling, so a target sits beside its symbol:
        # an index stored as SPX is watched as ^GSPC.
        symbol=watch_spelling(row["symbol"], MarketType(row.get("market") or "stock")),
        kind=row["kind"],
        value=row["value"],
        pct_from="now" if pct_from == "armed" else pct_from,
        armed_price=row.get("armed_price"),
        status=status,
        expires_at=row["expires_at"],
        fired_at=row.get("fired_at"),
        fired_price=row.get("fired_price"),
        created_at=row["created_at"],
    )


@router.get("/{thread_id}/market-watch", response_model=MarketWatchResponse)
async def get_market_watch(thread_id: str, x_user_id: ReadUserId):
    """Current market-watch symbols and price targets for a thread: its
    owner's, or a shared workspace's, which every member watches."""
    await thread_access(thread_id, x_user_id)
    if not await user_feature_enabled(x_user_id, "market_watch"):
        return MarketWatchResponse(thread_id=thread_id, symbols=[])
    symbols = await get_watchlist(thread_id)
    try:
        now = datetime.now(timezone.utc)
        targets = [_target_out(r, now) for r in await list_thread_targets(thread_id)]
    except Exception:
        # The chip and the panel poll this; losing the targets for one read
        # must not take the watch list down with them.
        logger.warning(
            "[MarketWatch] listing targets failed thread_id=%s", thread_id, exc_info=True
        )
        targets = []
    return MarketWatchResponse(thread_id=thread_id, symbols=symbols, targets=targets)


@router.delete(
    "/{thread_id}/market-watch/targets/{target_id}",
    response_model=MarketWatchTargetCancelResponse,
)
async def cancel_market_watch_target(
    thread_id: str, target_id: UUID, x_user_id: CurrentUserId
):
    """Cancel one armed target; ``cancelled`` is False when it was not armed.

    Not gated on the feature: turning market watch off must never leave an
    owner unable to stop a target armed before. Any member of a shared
    workspace may cancel one, as any member may stop a turn there.
    """
    await thread_access(thread_id, x_user_id)
    rows = await cancel_targets(thread_id, target_id=str(target_id))
    if rows:
        await targets_changed(thread_id)
    return MarketWatchTargetCancelResponse(cancelled=bool(rows))
