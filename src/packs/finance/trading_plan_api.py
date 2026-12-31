"""The user's side of trading plans: see them, change one still waiting, and
end or pause one in force.

A plan is approved on its card, by the answer to the interrupt that proposed
it. Here a plan's limits can change only while it waits, so what the user
approved is what every order is held to. Writes take a signed-in session, as
the trading permission does: the agent proposes, only the user decides. Its
own ``la trading-plans list`` reads the list here.
"""

import logging
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, ConfigDict

from src.packs.finance.database import trading_plans as db
from src.packs.finance.trading_plan_gate import plan_view, was_edited
from src.packs.finance.trading_plans import PlanStatus, PlanTerms, in_words, left_words, plain
from src.server.pack_api.http import (
    CallWorkspaceId,
    CurrentUserId,
    FromComputer,
    PersonalAgentUserId,
)

router = APIRouter(prefix="/api/v1/users/me/trading-plans", tags=["Trading plans"])
logger = logging.getLogger(__name__)

_IN_FORCE = (PlanStatus.ACTIVE, PlanStatus.PAUSED)
_ALL = tuple(PlanStatus)


class PlanChange(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["active", "paused", "stopped"]


def _ending(account: str) -> str:
    return f"ending {account[-4:]}"


def _masked(terms: PlanTerms) -> PlanTerms:
    """For what lands in a command's output, which a shared chat shows."""
    if not terms.account:
        return terms
    return terms.model_copy(update={"account": _ending(terms.account)})


def _out(row: dict[str, Any], *, to_agent: bool = False) -> dict[str, Any]:
    terms = PlanTerms.model_validate(row["terms"])
    used = row.get("used")
    view = plan_view(row)
    if to_agent:
        # The agent's own words can name the account as well, and still name
        # the one it asked for once the user picks another.
        for account in filter(None, {terms.account, row["proposed_terms"].get("account")}):
            view |= {k: view[k].replace(account, _ending(account)) for k in ("name", "reason")}
    return {
        **view,
        "terms": _masked(terms).to_json() if to_agent else row["terms"],
        "edited": was_edited(row),
        "workspace_id": row["workspace_id"],
        "thread_id": row["thread_id"],
        "status_reason": row["status_reason"],
        "expired": terms.expired(),
        "summary": _summary(terms, used),
        "used_quantity": plain(used.quantity) if used and used.quantity is not None else None,
        "used_value": plain(used.value) if used and used.value is not None else None,
        "decided_at": row["decided_at"],
        "created_at": row["created_at"],
    }


def _summary(terms: PlanTerms, used: Any) -> str:
    """The plan on one line, for the agent."""
    left = left_words(terms, used) if used else None
    return in_words(_masked(terms)) + (f"; {left}" if left else "")


def _found(row: dict[str, Any] | None) -> dict[str, Any]:
    if row is None:
        raise HTTPException(status_code=404, detail="Trading plan not found")
    return row


@router.get("")
async def list_plans(
    user: PersonalAgentUserId,
    here: CallWorkspaceId,
    from_computer: FromComputer,
    show: Annotated[Literal["in_force", "all"], Query()] = "in_force",
):
    """The plans an order can go out under and the ones paused, newest first;
    ``all`` adds those that ended or were never approved. A command the agent
    ran sees the ones that hold in the workspace it ran in, and any request from
    a computer masked accounts, since what it prints is shown in the chat."""
    rows = await db.list_plans(
        user, _IN_FORCE if show == "in_force" else _ALL, workspace_id=here
    )
    return {"items": [_out(row, to_agent=from_computer) for row in rows]}


@router.get("/{plan_id}")
async def get_plan(plan_id: UUID, user: CurrentUserId):
    return _out(_found(await db.get_plan(user, str(plan_id))))


@router.put("/{plan_id}/terms")
async def edit_terms(plan_id: UUID, terms: PlanTerms, user: CurrentUserId):
    """Change the limits of a plan before it is approved."""
    if terms.expired():
        raise HTTPException(status_code=422, detail="expires_at is in the past")
    row = await db.edit_plan(user, str(plan_id), terms)
    if row is None:
        _found(await db.get_plan(user, str(plan_id)))
        raise HTTPException(
            status_code=409, detail="This plan was already answered, so its limits are settled"
        )
    return _out(row)


@router.patch("/{plan_id}")
async def change_status(plan_id: UUID, body: PlanChange, user: CurrentUserId):
    """Pause, resume or stop a plan the user approved. One still waiting is
    approved on its card and nowhere else."""
    current = _found(await db.get_plan(user, str(plan_id)))
    if current["status"] == PlanStatus.PROPOSED:
        raise HTTPException(status_code=409, detail="This plan is waiting for an answer in its chat")
    if current["status"] not in _IN_FORCE:
        raise HTTPException(status_code=409, detail="This plan already ended")
    row = await db.move_plan(user, str(plan_id), PlanStatus(body.status), reason="user")
    if row is None:
        row = _found(await db.get_plan(user, str(plan_id)))
        # Already there, from another tab or a repeat of the request, is done.
        if row["status"] != body.status:
            if row["status"] == PlanStatus.PAUSED:
                raise HTTPException(
                    status_code=409,
                    detail="Your trading permission takes no trading plans. Set it to Approve plans first.",
                )
            raise HTTPException(status_code=409, detail="This plan already ended")
    return _out({**row, "used": current.get("used")})
