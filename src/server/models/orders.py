"""One ledger row as every surface reads it: the orders API and the chat receipt.

The ledger stores the whole normalized order, including the vendor's untouched
``raw`` body and the ``extras`` no field could name. Neither leaves here, so a
reader cannot come to depend on a vendor's own payload shape through either
door.

There is one projection because there is one row. ``attempt_row_to_response``
is the only place a raw row is read, and the API answers with it while
``receipt_from_attempt`` re-wraps the same values in the envelope the chat card
routes on: two wire shapes, never two readings of the row.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel

from src.packs.finance.order_governance import RECEIPT_KEY
from src.server.services.brokerage_orders import AttemptStatus, Failure

# The summary's fields, in the order a reader meets them. Anything the ledger
# carries and this tuple does not name (``raw``, ``extras``, and the vendor,
# mode and account already answered by their own columns) stays behind.
_SUMMARY_FIELDS = (
    "broker_label",
    "asset_class",
    "target_ref",
    "instrument",
    "side",
    "qty",
    "notional",
    "currency",
    "order_type",
    "limit_price",
    "stop_price",
    "time_in_force",
    "session",
    "note",
)


# Why an open order's status may be old: its brokerage connection is gone, which
# signing in again puts right, or a working one is giving no answer.
StaleReason = Literal["disconnected", "unanswered"]


class OrderFailure(BaseModel):
    kind: str
    code: str | None = None
    message: str | None = None


class OrderPlanMiss(BaseModel):
    """Why no plan covered an order: a code the client words, and the figures
    its sentence holds."""

    code: str
    params: dict[str, str] = {}


class OrderPlan(BaseModel):
    """The trading plan an order went out under, or with a ``miss`` the one
    that came closest to covering it."""

    plan_id: str
    name: str
    miss: OrderPlanMiss | None = None


class OrderFile(BaseModel):
    """A file an order or a plan rested on, as it was when it was attached.
    ``sha256`` names the copy; the rest is where it came from."""

    name: str
    mime_type: str
    size: int
    sha256: str
    saved_at: datetime
    source: Literal["drive", "workspace"]
    path: str
    #: Others hold the original with the user, so the copy opens only while
    #: the user still reaches it.
    shared: bool = False
    #: The workspace it is a file of, or the shared one whose grant reached the
    #: Drive space it came from.
    workspace_id: str | None = None
    space_id: str | None = None
    #: The Drive space's folder, as the agent's file tools name it.
    folder: str | None = None
    entry_id: str | None = None
    #: The Drive's version of it, whose number stands for these bytes only
    #: for a memo.
    seq: int | None = None
    memo: bool = False


class OrderRationalePlan(BaseModel):
    """The trading plan an order followed, as the plan stood. It says nothing
    of permission: ``OrderAttempt.plan`` does."""

    plan_id: str
    name: str
    reason: str
    #: Whether the user changed the limits after the agent wrote ``reason``.
    edited: bool = False
    files: list[OrderFile] = []


class OrderRationale(BaseModel):
    """What an order rested on, written with it and never changed."""

    reason: str | None = None
    files: list[OrderFile] = []
    plan: OrderRationalePlan | None = None


class OrderFees(BaseModel):
    """What the brokerage charged, as an amount and the currency it is in."""

    amount: str
    currency: str


class OrderSummary(BaseModel):
    """The normalized order, flattened. Decimals travel as strings, as stored."""

    broker_label: str | None = None
    asset_class: str | None = None
    # The vendor order this call acts on: a cancel, a replace, a confirm and an
    # unstage all name one, and it is what makes them readable as a pair with
    # the placement they came from.
    target_ref: str | None = None
    instrument: dict[str, Any] | None = None
    side: str | None = None
    qty: str | None = None
    notional: dict[str, Any] | None = None
    currency: str | None = None
    order_type: str | None = None
    limit_price: str | None = None
    stop_price: str | None = None
    time_in_force: str | None = None
    session: str | None = None
    note: str | None = None


class OrderAmendment(BaseModel):
    """A later call on an order that the broker took."""

    attempt_id: str
    action: str
    order: OrderSummary | None = None
    dispatched_at: datetime | None = None
    plan: OrderPlan | None = None
    rationale: OrderRationale | None = None


class OrderAttempt(BaseModel):
    attempt_id: str
    thread_id: str | None = None
    turn_index: int | None = None
    workspace_id: str | None = None
    conversation_response_id: str | None = None
    vendor: str
    server: str | None = None
    tool: str | None = None
    action: str | None = None
    mode: str | None = None
    account_ref: str | None = None
    asset_class: str | None = None
    order: OrderSummary | None = None
    status: str
    approval_required: bool = False
    # None where the user's plans had nothing to say about it.
    plan: OrderPlan | None = None
    rationale: OrderRationale | None = None
    decided_at: datetime | None = None
    decision_message: str | None = None
    # ``executed_at`` spends the approval; only ``dispatched_at`` says the call
    # left for the broker.
    executed_at: datetime | None = None
    dispatched_at: datetime | None = None
    completed_at: datetime | None = None
    vendor_order_id: str | None = None
    route: dict[str, Any] | None = None
    action_url: str | None = None
    # What the order did, as text: a quantity and an average price are exact
    # decimals at the vendor and a JSON number would round them on the way out.
    filled_qty: str | None = None
    avg_fill_price: str | None = None
    fees: OrderFees | None = None
    failure: OrderFailure | None = None
    parent_attempt_id: str | None = None
    # The order this call acts on. A cancel or a confirm names only an id, and
    # this is what that order was in words a reader knows.
    target_order: OrderSummary | None = None
    # What was asked of this order since, oldest first. Asked, not done: a
    # broker that answers an amend with nothing leaves the ledger knowing only
    # that the order is still there.
    amendments: list[OrderAmendment] = []
    # Whether it can still move, as the list is ordered and filtered by.
    is_open: bool = False
    # None while it is being read as usual. Otherwise ``status`` is only how it
    # stood at ``updated_at``.
    stale_reason: StaleReason | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    # When a complete vendor listing first lacked this order. An end the
    # vendor named in its own listing clears it and an end founded on the
    # order leaving the list keeps it, so on a handed-off attempt it says
    # whether the vendor ever told us how the order ended.
    unlisted_at: datetime | None = None


class OrderAttemptList(BaseModel):
    items: list[OrderAttempt]
    next_cursor: str | None = None


class OrderFacets(BaseModel):
    """The values each filter of the list takes for this user."""

    vendors: list[str]
    modes: list[str]
    asset_classes: list[str]
    handed_off: bool


def _summary(order: Any) -> OrderSummary | None:
    if not isinstance(order, dict):
        return None
    return OrderSummary(**{k: order.get(k) for k in _SUMMARY_FIELDS})


def _fees(fees: Any) -> OrderFees | None:
    if not isinstance(fees, dict) or fees.get("amount") is None:
        return None
    return OrderFees(
        amount=str(fees["amount"]), currency=str(fees.get("currency") or "")
    )


def _failure(failure: Any) -> OrderFailure | None:
    """The stored failure through the domain's own reader, never a second one."""
    if not isinstance(failure, dict):
        return None
    return OrderFailure(**Failure.from_json(failure).to_json())


def attempt_row_to_response(
    row: dict[str, Any], *, stale_reason: StaleReason | None = None
) -> OrderAttempt:
    """One ``order_attempts`` row as the API answers it.

    ``asset_class`` is lifted out of the stored order because it is what the
    list filters on, and a caller should not have to reach into a nested object
    to read back the facet it just asked for.
    """
    order = row.get("order_json")
    summary = _summary(order)
    return OrderAttempt(
        attempt_id=str(row["attempt_id"]),
        thread_id=_opt_str(row.get("thread_id")),
        turn_index=row.get("turn_index"),
        workspace_id=_opt_str(row.get("workspace_id")),
        conversation_response_id=_opt_str(row.get("conversation_response_id")),
        vendor=str(row.get("vendor") or ""),
        server=row.get("server"),
        tool=row.get("tool"),
        action=row.get("action"),
        mode=row.get("mode"),
        account_ref=row.get("account_ref"),
        asset_class=summary.asset_class if summary else None,
        order=summary,
        status=str(row.get("status") or ""),
        approval_required=bool(row.get("approval_required")),
        plan=OrderPlan.model_validate(row["plan"]) if row.get("plan") else None,
        rationale=_rationale(row.get("rationale")),
        decided_at=row.get("decided_at"),
        decision_message=row.get("decision_message"),
        executed_at=row.get("executed_at"),
        dispatched_at=row.get("dispatched_at"),
        completed_at=row.get("completed_at"),
        vendor_order_id=row.get("vendor_order_id"),
        route=row.get("route") if isinstance(row.get("route"), dict) else None,
        action_url=_opt_str(row.get("action_url")),
        filled_qty=_opt_str(row.get("filled_qty")),
        avg_fill_price=_opt_str(row.get("avg_fill_price")),
        fees=_fees(row.get("fees")),
        # On a call still out with the brokerage it is a refusal held for if the
        # call comes back unsent, and it may not (``_refuse_unsent``).
        failure=None
        if row.get("status") == AttemptStatus.SUBMITTING
        else _failure(row.get("failure")),
        parent_attempt_id=_opt_str(row.get("parent_attempt_id")),
        target_order=_summary(row.get("target_order_json")),
        amendments=[
            OrderAmendment(
                attempt_id=a["attempt_id"],
                action=a["action"],
                order=_summary(a["order_json"]),
                dispatched_at=a["dispatched_at"],
                plan=OrderPlan.model_validate(a["plan"]) if a.get("plan") else None,
                rationale=_rationale(a.get("rationale")),
            )
            for a in row.get("amendments") or ()
        ],
        is_open=bool(row.get("is_open")),
        stale_reason=stale_reason,
        created_at=row.get("created_at"),
        updated_at=row.get("updated_at"),
        unlisted_at=row.get("unlisted_at"),
    )


def _rationale(stored: Any) -> OrderRationale | None:
    return OrderRationale.model_validate(stored) if stored else None


def _opt_str(value: Any) -> str | None:
    return None if value is None else str(value)


def order_summary(attempt: OrderAttempt) -> dict[str, Any]:
    """The flat map the approval card and the receipt both draw the order from.

    Flat because the card reads one map: what the call is, then what it is
    about. An order field the ledger has no value for is left out rather than
    sent as a null, so the card can ask whether a key is there.
    """
    summary: dict[str, Any] = {
        "vendor": attempt.vendor,
        "tool": attempt.tool,
        "action": attempt.action,
        "mode": attempt.mode,
        "account_ref": attempt.account_ref,
    }
    order = attempt.order.model_dump(exclude_none=True) if attempt.order else {}
    for key, value in order.items():
        if key not in summary:
            summary[key] = value
    if attempt.plan is not None:
        summary["plan"] = attempt.plan.model_dump(exclude_none=True)
    if attempt.rationale is not None:
        summary["rationale"] = attempt.rationale.model_dump(mode="json", exclude_none=True)
    return summary


def receipt_from_attempt(
    attempt: OrderAttempt, *, raw_status: str | None = None
) -> dict[str, Any]:
    """The artifact fragment the chat card is drawn from.

    Everything comes off the row, because completion persists the fill, the
    fees and the vendor's page: the one thing no column holds is ``raw_status``,
    the vendor's own word for the state, which a receipt replayed long after
    the turn therefore does without. ``type`` rides alongside because the
    client routes an artifact to its card by that field.
    """
    return {
        "type": RECEIPT_KEY,
        RECEIPT_KEY: {
            "attempt_id": attempt.attempt_id,
            "vendor": attempt.vendor,
            "tool": attempt.tool,
            "action": attempt.action,
            "mode": attempt.mode,
            "account_ref": attempt.account_ref,
            "order": order_summary(attempt),
            "outcome": {
                "status": attempt.status,
                "raw_status": raw_status,
                "vendor_order_id": attempt.vendor_order_id,
                "route": dict(attempt.route or {}),
                "filled_qty": attempt.filled_qty,
                "avg_fill_price": attempt.avg_fill_price,
                "fees": attempt.fees.model_dump() if attempt.fees else None,
                "action_url": attempt.action_url,
                "failure": attempt.failure.model_dump() if attempt.failure else None,
                # The reason a person gave when they rejected: the receipt is
                # the only place the chat draws it from once the card settled.
                "decision_message": attempt.decision_message,
                "executed_at": _iso(attempt.executed_at),
                "completed_at": _iso(attempt.completed_at),
                "unlisted_at": _iso(attempt.unlisted_at),
            },
        },
    }


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()
