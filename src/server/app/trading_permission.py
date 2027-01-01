"""The user's trading permission: read it, and change it.

Its own endpoint rather than a preference key: preferences are written by the
agent too (its profile files and its preference tool), and a level that lets
orders skip approval must only ever come from the user accepting the agreement.
"""

import logging
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, model_validator

from src.packs.finance.database.trading_permission import (
    current_levels,
    get_trading_permission_row,
    levels_of_row,
    set_trading_permission,
)
from src.server.services import activity
from src.server.services.activity import Action
from src.server.services.trading_permission import (
    TRADING_AGREEMENT_VERSION,
    RationaleRule,
    TradingPermission,
)
from src.server.utils.api import CurrentUserId, handle_api_exceptions

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["Users"])


class TradingPermissionResponse(BaseModel):
    #: The level for real money, instructions staged at a brokerage included.
    level: TradingPermission
    #: The level for orders in a brokerage's simulated account.
    paper_level: TradingPermission
    #: Whether a real-money order says what it rests on, and a paper one.
    rationale_rule: RationaleRule
    paper_rationale_rule: RationaleRule
    #: The agreement a client must send back to choose a level that needs one.
    agreement_version: int = TRADING_AGREEMENT_VERSION
    agreed_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class TradingPermissionUpdate(BaseModel):
    #: Any of the four; one left out stays as it is.
    level: Optional[TradingPermission] = None
    paper_level: Optional[TradingPermission] = None
    rationale_rule: Optional[RationaleRule] = None
    paper_rationale_rule: Optional[RationaleRule] = None
    #: Required, and must be the current version, for a live level that lets
    #: an order out with no approval of its own; ignored for one that asks.
    agreement_version: Optional[int] = None

    @model_validator(mode="after")
    def _names_a_change(self) -> "TradingPermissionUpdate":
        if not (self.level or self.paper_level or self.rationale_rule or self.paper_rationale_rule):
            raise ValueError("name a level, a paper_level, a rationale_rule or a paper_rationale_rule")
        return self


def _response(row: dict | None) -> TradingPermissionResponse:
    levels = levels_of_row(row)
    return TradingPermissionResponse(
        level=levels.live,
        paper_level=levels.paper,
        rationale_rule=levels.live_rationale,
        paper_rationale_rule=levels.paper_rationale,
        # A stale acceptance granted nothing, so it is not shown as agreed.
        agreed_at=row["agreed_at"] if row and levels.live.needs_agreement else None,
        updated_at=row["updated_at"] if row else None,
    )


@router.get(
    "/users/me/trading-permission", response_model=TradingPermissionResponse
)
@handle_api_exceptions("get trading permission", logger)
async def get_trading_permission(user_id: CurrentUserId):
    return _response(await get_trading_permission_row(user_id))


@router.put(
    "/users/me/trading-permission", response_model=TradingPermissionResponse
)
@handle_api_exceptions("update trading permission", logger)
async def update_trading_permission(
    body: TradingPermissionUpdate, user_id: CurrentUserId
):
    if (
        body.level is not None
        and body.level.needs_agreement
        and body.agreement_version != TRADING_AGREEMENT_VERSION
    ):
        raise HTTPException(
            status_code=422,
            detail=(
                "this level lets orders skip your approval, so it needs the "
                f"current agreement (version {TRADING_AGREEMENT_VERSION}) accepted"
            ),
        )
    if body.level is not None:
        await _refuse_raise_under_policy(user_id, body.level)
    row, previous = await set_trading_permission(
        user_id,
        live=body.level,
        paper=body.paper_level,
        live_rationale=body.rationale_rule,
        paper_rationale=body.paper_rationale_rule,
    )
    levels = levels_of_row(row)
    if (levels.live, levels.paper) != (previous.live, previous.paper):
        activity.record(
            user_id, Action.TRADING_PERMISSION_CHANGED,
            detail={
                "from": previous.live.value, "to": levels.live.value,
                "paper_from": previous.paper.value, "paper_to": levels.paper.value,
            },
        )
    return _response(row)


async def _refuse_raise_under_policy(user_id: str, level: TradingPermission) -> None:
    """Refuse raising the live level while the policy withholds trading;
    keeping or lowering it always works. The row is read only when the policy
    asks."""
    from src.server.services.policy import TRADING
    from src.server.services.account import require_policy

    if level is TradingPermission.NO_TRADING:
        return
    policy = await require_policy(user_id)
    if policy.allows(TRADING):
        return
    if level.rank > (await current_levels(user_id)).live.rank:
        policy.require(TRADING, "Raising the trading permission")
