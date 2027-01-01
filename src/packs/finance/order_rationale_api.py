"""What orders and trading plans rested on, read back: the files kept with
one, and the agent's own answer about past orders.

A file is named by the digest of its copy, among those its order or plan
kept, and only its owner opens it. The agent's answer is its own small shape
rather than the Orders API's, whose rows name accounts and the brokerage's ids:
what a command prints is shown in the chat.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Response
from pydantic import BaseModel

from src.packs.finance import order_rationale
from src.packs.finance.database import order_history
from src.packs.finance.database.trading_plans import get_plan
from src.packs.finance.trading_plans import ending
from src.server.models.orders import (
    OrderAmendment,
    OrderAttempt,
    OrderFile,
    OrderRationalePlan,
    OrderSummary,
    attempt_row_to_response,
)
from src.server.pack_api.files import drive_now, kept_file, still_reaches
from src.server.pack_api.http import CurrentUserId, PersonalAgentUserId
from src.server.services.brokerage_capabilities import OrderAction
from src.server.services.brokerage_orders.view import order_view, plain

router = APIRouter(prefix="/api/v1", tags=["Orders"])


class FileNow(BaseModel):
    """A Drive file an order rested on, since."""

    space_id: str
    entry_id: str
    #: Where it is now, None once deleted from the Drive.
    path: str | None
    seq: int | None


class FilesNow(BaseModel):
    #: One for each Drive file the user can still look for; the rest are left out.
    items: list[FileNow]


def _files(rationale: Any) -> list[OrderFile]:
    return [*rationale.files, *(rationale.plan.files if rationale.plan else ())] if rationale else []


async def _order(user_id: str, attempt_id: UUID) -> OrderAttempt:
    row = await order_history.get_order(user_id, str(attempt_id))
    if row is None:
        raise HTTPException(status_code=404, detail="Order not found")
    return attempt_row_to_response(row)


async def _opened(
    user_id: str, files: Iterable[OrderFile], sha256: str, download: bool
) -> Response:
    # The same bytes can have come from two places: either one opens them.
    named = sorted((f for f in files if f.sha256 == sha256), key=lambda f: f.shared)
    if not named:
        raise HTTPException(status_code=404, detail="File not found")
    for found in named:
        if not found.shared or await still_reaches(
            user_id, space_id=found.space_id, workspace_id=found.workspace_id
        ):
            break
    else:
        raise HTTPException(
            status_code=403,
            detail="This file came from a place shared with you that you no longer have access to",
        )
    return await kept_file(
        order_rationale.PACK,
        user_id,
        sha256,
        name=found.name,
        mime_type=found.mime_type,
        download=download,
    )


async def _now(user_id: str, files: Iterable[OrderFile]) -> FilesNow:
    # Once each: an order and its plan can rest on two versions of one file.
    named = list(
        dict.fromkeys(
            (f.space_id, f.entry_id) for f in files if f.space_id and f.entry_id
        )
    )
    found = await asyncio.gather(*(drive_now(user_id, *key) for key in named))
    return FilesNow(
        items=[
            FileNow(space_id=space, entry_id=entry, path=now.path, seq=now.seq)
            for (space, entry), now in zip(named, found, strict=True)
            if now is not None
        ]
    )


@router.get("/orders/{attempt_id}/files")
async def order_files_now(attempt_id: UUID, user_id: CurrentUserId) -> FilesNow:
    """How the Drive files the order rested on stand today."""
    return await _now(user_id, _files((await _order(user_id, attempt_id)).rationale))


@router.get("/orders/{attempt_id}/files/{sha256}")
async def open_order_file(
    attempt_id: UUID, sha256: str, user_id: CurrentUserId, download: bool = False
) -> Response:
    """A file the order rested on, or its plan did, as it was then."""
    return await _opened(
        user_id, _files((await _order(user_id, attempt_id)).rationale), sha256, download
    )


async def _plan_files(user_id: str, plan_id: UUID) -> list[OrderFile]:
    row = await get_plan(user_id, str(plan_id))
    if row is None:
        raise HTTPException(status_code=404, detail="Trading plan not found")
    return [OrderFile.model_validate(f) for f in row["files"] or ()]


@router.get("/users/me/trading-plans/{plan_id}/files")
async def plan_files_now(plan_id: UUID, user_id: CurrentUserId) -> FilesNow:
    """How the Drive files the plan rests on stand today."""
    return await _now(user_id, await _plan_files(user_id, plan_id))


@router.get("/users/me/trading-plans/{plan_id}/files/{sha256}")
async def open_plan_file(
    plan_id: UUID, sha256: str, user_id: CurrentUserId, download: bool = False
) -> Response:
    """A file the plan rests on, as it was when the plan was proposed."""
    files = await _plan_files(user_id, plan_id)
    return await _opened(user_id, files, sha256, download)


# -- the agent's answer ---------------------------------------------------------


class PastFile(BaseModel):
    name: str
    #: ``memo v3``, or when a file with no version to name was kept.
    version: str
    #: Where it was, as the agent's file tools name it; the file there may
    #: have changed since.
    path: str
    #: The workspace ``path`` is in, which need not be the one asking; None
    #: for a Drive file, whose path says it all.
    workspace_id: str | None = None


class PastPlan(BaseModel):
    plan_id: str
    name: str
    reason: str
    #: The user changed the limits after the agent wrote ``reason``.
    edited: bool
    files: list[PastFile]


class PastChange(BaseModel):
    """A change or a cancellation sent for the order, with why."""

    at: str
    action: str
    #: What it asked for, such as ``40 at 350, stop 345``, and the type,
    #: duration or session it changed; empty for a cancellation.
    terms: str
    #: The trading plan that let it out, by name, as its order's ``sent_under``.
    sent_under: str | None = None
    reason: str | None = None
    files: list[PastFile] = []
    #: The plan it followed, where its order followed another or none.
    plan: PastPlan | None = None


Approval = Literal[
    "placed outside the app",
    "the user approved it",
    "sent under a trading plan",
    "sent without asking",
    "never sent",
]


class PastOrder(BaseModel):
    order_id: str
    proposed_at: str
    summary: str
    status: str
    filled: str | None = None
    mode: str | None = None
    approval: Approval
    #: The trading plan that let it out, by name. ``plan`` is the one it
    #: follows, which the agent can name another for.
    sent_under: str | None = None
    reason: str | None = None
    files: list[PastFile] = []
    plan: PastPlan | None = None
    changes: list[PastChange] = []


class PastOrders(BaseModel):
    items: list[PastOrder]
    next_cursor: str | None = None


def _past_file(f: OrderFile) -> PastFile:
    return PastFile(
        name=f.name,
        version=f"memo v{f.seq}"
        if f.memo
        else f"saved {f.saved_at:%Y-%m-%d %H:%M} UTC",
        path=f".agents/drive/{f.folder}/{f.path}" if f.folder else f.path,
        workspace_id=f.workspace_id if f.source == "workspace" else None,
    )


def _past_change(change: OrderAmendment, order: OrderAttempt) -> PastChange:
    rationale, asked = change.rationale, change.order
    followed = order.rationale.plan.plan_id if order.rationale and order.rationale.plan else None
    return PastChange(
        at=change.dispatched_at.isoformat() if change.dispatched_at else "",
        action=change.action,
        terms=_terms(asked, order.order) if asked else "",
        sent_under=_unnamed(change.plan.name, order)
        if change.plan and change.plan.miss is None
        else None,
        reason=_unnamed(rationale.reason, order) if rationale and rationale.reason else None,
        files=[_past_file(f) for f in rationale.files] if rationale else [],
        plan=_past_plan(rationale.plan, order)
        if rationale and rationale.plan and rationale.plan.plan_id != followed
        else None,
    )


def _terms(asked: OrderSummary, placed: OrderSummary | None) -> str:
    size = plain(asked.qty) if asked.qty else ""
    if not size and asked.notional and (amount := asked.notional.get("amount")):
        size = f"{plain(amount)} {asked.notional.get('currency') or ''}".strip()
    limit = f"at {plain(asked.limit_price)}" if asked.limit_price else ""
    stop = f"stop {plain(asked.stop_price)}" if asked.stop_price else ""
    new = [
        str(now).replace("_", " ")
        for field in ("order_type", "time_in_force", "session")
        if (now := getattr(asked, field)) and now != getattr(placed, field, None)
    ]
    return ", ".join(x for x in (f"{size} {limit}".strip(), stop, *new) if x)


def _past_plan(plan: OrderRationalePlan, order: OrderAttempt) -> PastPlan:
    return PastPlan(
        plan_id=plan.plan_id,
        name=_unnamed(plan.name, order),
        reason=_unnamed(plan.reason, order),
        edited=plan.edited,
        files=[_past_file(f) for f in plan.files],
    )


def _approval(order: OrderAttempt) -> Approval:
    if order.action == OrderAction.WATCH:
        return "placed outside the app"
    if order.dispatched_at is None:
        return "never sent"
    if order.approval_required:
        return "the user approved it"
    if order.plan and order.plan.miss is None:
        return "sent under a trading plan"
    return "sent without asking"


def _trade(row: Mapping[str, Any]) -> Mapping[str, Any]:
    """``row`` with the order it acts on under its own terms: a change names
    that order by id and little else. ``tradeOf`` does the same for the web."""
    target = row.get("target_order_json")
    if not target:
        return row
    own = {k: v for k, v in (row.get("order_json") or {}).items() if v is not None}
    if own.get("order_type", target.get("order_type")) != target.get("order_type"):
        target = {**target, "limit_price": None, "stop_price": None}
    if "qty" in own or "notional" in own:
        target = {**target, "qty": None, "notional": None}
    # A broker that restates what is traded does so by a code.
    traded = {k: v for k in ("instrument", "asset_class") if (v := target.get(k)) is not None}
    return {**row, "order_json": {**target, **own, **traded}}


def _past(row: Mapping[str, Any]) -> PastOrder:
    order = attempt_row_to_response(dict(row))
    trade = _trade(row)
    view = order_view(trade)
    acts = f"{order.action}: " if trade is not row else ""
    rationale = order.rationale
    plan = rationale.plan if rationale else None
    approval = _approval(order)
    filled = None
    if order.filled_qty and float(order.filled_qty):
        filled = plain(order.filled_qty)
        if order.avg_fill_price:
            filled += f" at {plain(order.avg_fill_price)}"
    return PastOrder(
        order_id=order.attempt_id,
        proposed_at=order.created_at.isoformat() if order.created_at else "",
        summary=acts + _unnamed(view.summary, order)
        if view
        else f"{order.action or 'order'} at {order.vendor}",
        status=order.status,
        filled=filled,
        mode=order.mode,
        approval=approval,
        sent_under=_unnamed(order.plan.name, order)
        if order.plan and approval == "sent under a trading plan"
        else None,
        reason=_unnamed(rationale.reason, order) if rationale and rationale.reason else None,
        files=[_past_file(f) for f in rationale.files] if rationale else [],
        plan=_past_plan(plan, order) if plan else None,
        changes=[_past_change(c, order) for c in order.amendments],
    )


def _unnamed(text: str, order: OrderAttempt) -> str:
    """Words that can name the account, with it masked."""
    account = order.account_ref
    return text.replace(account, ending(account)) if account else text


@router.get("/users/me/past-orders")
async def past_orders(
    user_id: PersonalAgentUserId,
    symbol: str | None = None,
    cursor: str | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> PastOrders:
    """The user's orders, open ones first, then newest first, each with what
    it rested on."""
    try:
        rows, after = await order_history.list_orders(
            user_id,
            symbol=symbol.strip().upper() if symbol else None,
            cursor=cursor,
            limit=limit,
        )
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid cursor") from None
    return PastOrders(items=[_past(row) for row in rows], next_cursor=after)


@router.get("/users/me/past-orders/{order_id}")
async def past_order(order_id: str, user_id: PersonalAgentUserId) -> PastOrder:
    # Text, since a brokerage's own id is what the agent often has at hand.
    try:
        row = await order_history.get_order(user_id, str(UUID(order_id)))
    except ValueError:
        row = None
    if row is None:
        raise HTTPException(
            status_code=404,
            detail="No order has this id. `la orders list` shows each order's id, "
            "which is not the brokerage's",
        )
    return _past(row)
