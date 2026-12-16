"""Account-owned MarketView layouts. Agents can propose, only the user can commit."""

from typing import Annotated, Literal
from uuid import UUID

from chartkit.schema import Timeframe
from fastapi import APIRouter, HTTPException, Query
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from src.packs.finance import layout_inspection
from src.packs.finance.database import market_layouts as db
from src.server.pack_api.http import CurrentUserId, PersonalAgentUserId

router = APIRouter(prefix="/api/v1/users/me/market-layouts", tags=["Market layouts"])
router.include_router(layout_inspection.router)
Ticker = Annotated[str, Field(pattern=r"^[A-Z0-9^][A-Z0-9.^=_:-]{0,39}$")]
Period = Annotated[int, Field(strict=True, ge=3, le=200)]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Pane(Strict):
    study: Literal[
        "price",
        "breakout",
        "index",
        "strength",
        "volume",
        "drawdown",
        "correlation",
        "volatility",
        "rsi",
    ]
    symbol: Literal["$symbol"] | Ticker
    timeframe: Timeframe | None = None
    benchmark: Ticker | None = None
    period: Period | None = None
    ma: list[Period] | None = Field(default=None, min_length=1, max_length=4)
    draw: str | None = Field(default=None, min_length=1, max_length=16000)
    candle: (
        Literal["standard", "hollow", "heikin-ashi", "ohlc", "volume-profile"] | None
    ) = None
    profileRange: Literal["visible", "previous"] | None = None
    volumeOverlays: list[Literal["session", "profile", "bubbles"]] | None = Field(
        default=None, max_length=3
    )

    @model_validator(mode="after")
    def check_study(self):
        if (
            self.candle is not None
            or self.profileRange is not None
            or self.volumeOverlays is not None
            or self.draw is not None
        ) and self.study not in {"price", "breakout"}:
            raise ValueError(
                "Candle types, drawings and volume overlays require a price or breakout pane"
            )
        if self.volumeOverlays and len(set(self.volumeOverlays)) != len(
            self.volumeOverlays
        ):
            raise ValueError("Choose each volume overlay once")
        if (self.period is not None) != (
            self.study not in {"price", "index", "drawdown"}
        ):
            raise ValueError(f"Check the period for {self.study}")
        if (self.benchmark is not None) != (
            self.study in {"index", "strength", "correlation"}
        ):
            raise ValueError(f"Check the benchmark for {self.study}")
        if self.ma and (
            self.study not in {"price", "breakout"} or len(set(self.ma)) != len(self.ma)
        ):
            raise ValueError("Use distinct moving averages on a price or breakout pane")
        return self


class CustomPanel(Strict):
    id: str = Field(pattern=r"^custom-[a-z0-9-]{1,32}$")
    title: str = Field(min_length=1, max_length=64)
    render: str = Field(min_length=1, max_length=32000)


Panel = Literal["monthly-returns", "similar-periods", "big-moves", "drawdowns", "squeezes", "opening-range"] | CustomPanel
ContextBars = Annotated[int, Field(strict=True, ge=0, le=252)]
Opacity = Annotated[float, Field(strict=True, ge=0.1, le=1)]


class SelectionRule(Strict):
    before: ContextBars | Literal["auto"]
    after: ContextBars
    opacity: dict[Literal["before", "selected", "after"], Opacity] | None = None


class Layout(Strict):
    name: str = Field(pattern=r"^[\p{L}\p{N}][\p{L}\p{N} .+&()_/-]{0,37}$")
    description: str | None = Field(
        default=None, max_length=160, pattern=r"^[^\p{Cc}]*$"
    )
    arrangement: Literal["grid", "stack"]
    timeframe: Timeframe = Field(default="1day", exclude_if=lambda v: v == "1day")
    sessions: int = Field(strict=True, ge=10, le=1260)
    panes: list[Pane] = Field(min_length=1, max_length=4)
    openingMinutes: Literal[5, 15, 30, 60] | None = None
    onSelect: dict[str, SelectionRule] | None = Field(default=None, min_length=1)
    panels: list[Panel] | None = Field(default=None, min_length=1, max_length=2)

    @model_validator(mode="after")
    def check_layout(self):
        if self.name.strip() != self.name:
            raise ValueError("Remove trailing spaces from the name")
        opening = "opening-range" in (self.panels or [])
        if opening and "squeezes" in (self.panels or []):
            raise ValueError("Choose just one price overlay panel")
        if opening:
            step = {"1min": 1, "5min": 5, "15min": 15, "30min": 30}.get(self.timeframe)
            if not step or (self.openingMinutes or 15) % step:
                raise ValueError("Choose 1, 5, 15 or 30 minute bars that divide the opening window evenly")
        if self.openingMinutes is not None and not opening:
            raise ValueError("Opening minutes require an opening range panel")
        if self.timeframe != "1day" and any(p in ("similar-periods", "monthly-returns") for p in self.panels or []):
            raise ValueError("Similar periods and monthly returns require daily bars")
        ids = [p if isinstance(p, str) else p.id for p in self.panels or []]
        if self.onSelect and not set(self.onSelect).issubset(ids):
            raise ValueError("Each onSelect key must name a panel in this layout")
        if self.panels and (
            len(set(ids)) != len(ids)
            or not any(
                p.study in {"price", "breakout"} and p.symbol == "$symbol" and p.timeframe is None
                for p in self.panes
            )
        ):
            raise ValueError(
                "Use distinct panels with a price or breakout pane following $symbol and the layout interval"
            )
        return self


class Proposal(Strict):
    layout: Layout
    draft_id: UUID | None = None
    draft_updated_at: AwareDatetime | None = None
    target_id: UUID | None = None
    base_revision: int | None = Field(default=None, strict=True, ge=1)

    @model_validator(mode="after")
    def check_target(self):
        if (self.draft_id is None) != (self.draft_updated_at is None):
            raise ValueError("Supply draft_id and draft_updated_at together")
        if (self.target_id is None) != (self.base_revision is None):
            raise ValueError(
                "Supply both target_id and base_revision to revise a layout"
            )
        return self


async def _result(operation):
    try:
        return await operation
    except db.Conflict as exc:
        raise HTTPException(409, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(404, detail="Layout not found") from exc


@router.get("")
async def library(user: PersonalAgentUserId):
    return await db.library(user)


@router.get("/{key}")
async def read(key: UUID, user: PersonalAgentUserId):
    return await _result(db.get(user, key))


@router.post("/previews", status_code=201)
async def preview(body: Proposal, user: PersonalAgentUserId):
    row = await _result(
        db.propose(
            user,
            body.layout.model_dump(exclude_none=True),
            body.target_id,
            body.base_revision,
            body.draft_id,
            body.draft_updated_at,
        )
    )
    return {**row, "path": f"/market?layout={row['id']}"}


@router.post("")
async def save(body: Proposal, user: CurrentUserId):
    return await _result(
        db.save(
            user,
            body.layout.model_dump(exclude_none=True),
            body.target_id,
            body.base_revision,
            body.draft_id,
            body.draft_updated_at,
        )
    )


@router.delete("/{key}", status_code=204)
async def remove(
    key: UUID,
    user: CurrentUserId,
    revision: int = Query(ge=0),
    draft_updated_at: AwareDatetime | None = None,
):
    if revision == 0 and draft_updated_at is None:
        raise HTTPException(422, "draft_updated_at is required to delete a preview")
    await _result(db.remove(user, key, revision, draft_updated_at))
