"""The Desk page's routes: the user's tracked plans."""

from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import Any, Literal

from fastapi import APIRouter, Query, Response
from pydantic import BaseModel

from src.packs.desk import store
from src.packs.desk.tools import PACK, PLANS_CHANGED
from src.server.pack_api.feed import publish_pack_event
from src.server.pack_api.http import CurrentUserId, pack_refusal

router = APIRouter(prefix="/api/v1/desk", tags=["Desk"])


class PlanResponse(BaseModel):
    plan_id: str
    workspace_id: str | None
    thread_id: str | None
    instrument: str
    quote_symbol: str | None
    venue: str
    reference_price: float | None
    headline: str
    bias: str
    valid_until: date
    setups: list[dict[str, Any]]
    rules: list[str]
    events: list[dict[str, Any]]
    file_path: str | None
    status: str
    created_at: datetime


class PlanListResponse(BaseModel):
    plans: list[PlanResponse]


class StatusRequest(BaseModel):
    status: Literal["open", "closed"]


def _plan(row: dict[str, Any]) -> PlanResponse:
    return PlanResponse(**{**row, "plan_id": str(row["plan_id"])})


def _plan_id(plan_id: str) -> str:
    try:
        return str(uuid.UUID(plan_id))
    except ValueError as e:
        raise pack_refusal(PACK, "not_found", "No such plan.", status_code=404) from e


@router.get("/plans", response_model=PlanListResponse)
async def list_plans(
    user_id: CurrentUserId,
    status: Literal["open", "closed", "superseded"] = "open",
    limit: int = Query(50, ge=1, le=200),
) -> PlanListResponse:
    return PlanListResponse(
        plans=[
            _plan(r)
            for r in await store.list_plans(user_id, status=status, limit=limit)
        ]
    )


@router.patch("/plans/{plan_id}", response_model=PlanResponse)
async def set_plan_status(
    plan_id: str, request: StatusRequest, user_id: CurrentUserId
) -> PlanResponse:
    row = await store.set_status(user_id, _plan_id(plan_id), request.status)
    if row is None:
        raise pack_refusal(PACK, "not_found", "No such plan.", status_code=404)
    await publish_pack_event(
        user_id, PACK, PLANS_CHANGED, change=request.status, plan_id=plan_id
    )
    return _plan(row)


@router.delete("/plans/{plan_id}", status_code=204)
async def delete_plan(plan_id: str, user_id: CurrentUserId) -> Response:
    if not await store.delete_plan(user_id, _plan_id(plan_id)):
        raise pack_refusal(PACK, "not_found", "No such plan.", status_code=404)
    await publish_pack_event(
        user_id, PACK, PLANS_CHANGED, change="deleted", plan_id=plan_id
    )
    return Response(status_code=204)
