"""The usage page's route: the signed-in person's own spend over a window."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from src.packs.usage import store
from src.server.pack_api.http import CurrentUserId

router = APIRouter(prefix="/api/v1/usage", tags=["Usage"])


class Totals(BaseModel):
    turns: int
    cost_usd: float
    #: Of ``cost_usd``, what ran on the person's own provider keys.
    own_key_cost_usd: float
    input_tokens: int
    cached_tokens: int
    output_tokens: int
    #: The first recorded turn in the window, null with none.
    first_at: datetime | None


class ModelUsage(BaseModel):
    model: str
    cost_usd: float
    calls: int
    input_tokens: int
    cached_tokens: int
    output_tokens: int


class DayUsage(BaseModel):
    day: date
    turns: int
    cost_usd: float


class WorkspaceUsage(BaseModel):
    workspace_id: str | None
    #: Null for a workspace since deleted for good.
    name: str | None
    deleted: bool
    turns: int
    cost_usd: float


class ServiceUsage(BaseModel):
    service: str
    count: int


class UsageResponse(BaseModel):
    days: int
    #: The zone the days are counted in, the person's own.
    timezone: str
    totals: Totals
    daily: list[DayUsage]
    models: list[ModelUsage]
    workspaces: list[WorkspaceUsage]
    services: list[ServiceUsage]


def _usd(value) -> float:
    return round(float(value or 0), 6)


RANGES = (7, 30, 90, 0)


@router.get("", response_model=UsageResponse)
async def get_usage(
    user_id: CurrentUserId,
    # An int, then checked: a Literal of ints refuses the query string's "90".
    days: int = Query(30, description="7, 30, 90, or 0 for all time"),
) -> UsageResponse:
    if days not in RANGES:
        raise HTTPException(status_code=422, detail="days must be 7, 30, 90 or 0")
    since = datetime.now(timezone.utc) - timedelta(days=days) if days else None
    data = await store.summary(user_id, since)
    models = [
        ModelUsage(
            model=m["model"],
            cost_usd=_usd(m["cost"]),
            calls=int(m["calls"]),
            input_tokens=int(m["input_tokens"]),
            cached_tokens=int(m["cached_tokens"]),
            output_tokens=int(m["output_tokens"]),
        )
        for m in data["models"]
    ]
    t = data["totals"]
    return UsageResponse(
        days=days,
        timezone=data["timezone"],
        totals=Totals(
            turns=int(t["turns"]),
            cost_usd=_usd(t["cost"]),
            own_key_cost_usd=_usd(t["own_key_cost"]),
            input_tokens=sum(m.input_tokens for m in models),
            cached_tokens=sum(m.cached_tokens for m in models),
            output_tokens=sum(m.output_tokens for m in models),
            first_at=t["first_at"],
        ),
        daily=[DayUsage(day=d["day"], turns=int(d["turns"]), cost_usd=_usd(d["cost"])) for d in data["daily"]],
        models=models,
        workspaces=[
            WorkspaceUsage(
                workspace_id=w["workspace_id"],
                name=w["name"],
                deleted=w["status"] in (None, "deleted"),
                turns=int(w["turns"]),
                cost_usd=_usd(w["cost"]),
            )
            for w in data["workspaces"]
        ],
        services=[ServiceUsage(service=s["service"], count=int(s["count"])) for s in data["services"]],
    )
