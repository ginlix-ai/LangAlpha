"""Exness, through the deployment's own server (``brokers/exness_mcp``).

Exness answers an order with nothing but an accepted operation, so the server
follows each one until it settles and reads the account before and after to
name what it made. Every order tool therefore answers one envelope, read
here: a ``status`` in the server's own words (``filled``, ``placed``,
``modified``, ``cancelled``, ``rejected``, ``failed``, ``pending``,
``unknown``), the ``operation_id``, and the id of what the call made or acted
on: ``position_id`` for a market open, ``order_id`` for a pending or SL/TP
order.

A market open settles at once and keeps the position's id, so the position is
what a later read asks after. A close is a deal against a position the open
already owns, so it claims no id of its own and settles where it stands. An
operation still pending when the call answered is followed by its own id, and
``route["kind"]`` says which of the three an id is, because the one status read
(``get_order_status``, ``demo_get_order_status`` for a demo account) is asked
by kind.

The ``demo_`` tools only ever run on a demo account, which the server checks on
every call, so they are paper orders; the others are live. Neither the call nor
the answer names an asset class the ledger has a word for (forex and CFDs), so
it is ``other``, and the instrument is Exness's own name for it.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from src.server.services.brokerage_capabilities import order_tool
from src.server.services.brokerage_orders._coerce import as_decimal, as_text, extras
from src.server.services.brokerage_orders.base import (
    MatchKey,
    OrderAdapter,
    ResultBody,
    StatusQuery,
    StatusReadError,
    VendorOrder,
    body_parts,
)
from src.server.services.brokerage_orders.models import (
    AttemptStatus,
    BrokerOrder,
    Failure,
    OpaqueRef,
    OrderMode,
    OrderOutcome,
)

VENDOR = "exness"
DEMO_PREFIX = "demo_"
LIVE_STATUS = "get_order_status"
PAPER_STATUS = DEMO_PREFIX + LIVE_STATUS

#: The server's settled words for a call.
_RESULT: dict[str, AttemptStatus] = {
    "filled": AttemptStatus.FILLED,
    "placed": AttemptStatus.WORKING,
    "modified": AttemptStatus.WORKING,
    "cancelled": AttemptStatus.CANCELLED,
    "rejected": AttemptStatus.REJECTED_BY_VENDOR,
    "failed": AttemptStatus.FAILED,
    "pending": AttemptStatus.SUBMITTED,
    "unknown": AttemptStatus.UNKNOWN,
}

#: Exness's order states, as the status read reports them.
_ORDER_STATES: dict[str, AttemptStatus] = {
    "pending_new": AttemptStatus.SUBMITTED,
    "placed": AttemptStatus.WORKING,
    "filled": AttemptStatus.FILLED,
    "cancelled": AttemptStatus.CANCELLED,
    "rejected": AttemptStatus.REJECTED_BY_VENDOR,
}

#: What a confirmed operation means, by the tool that sent it.
_CONFIRMED: dict[str, AttemptStatus] = {
    "open_position": AttemptStatus.FILLED,
    "close_position": AttemptStatus.FILLED,
    "place_pending_order": AttemptStatus.WORKING,
    "set_position_sltp": AttemptStatus.WORKING,
    "modify_order": AttemptStatus.WORKING,
    "cancel_order": AttemptStatus.CANCELLED,
}

_SIDES = {"buy": "buy", "sell": "sell"}
_KINDS = ("order", "position", "operation")


def _base(tool: str) -> str:
    name = (tool or "").strip().casefold()
    return name[len(DEMO_PREFIX):] if name.startswith(DEMO_PREFIX) else name


def _levels(args: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name in ("stop_loss_price", "take_profit_price", "price", "deviation"):
        value = as_text(args.get(name))
        if value is not None:
            out[name] = value
    for name in ("remove_stop_loss", "remove_take_profit"):
        if args.get(name):
            out[name] = True
    return out


_CONSUMED = {
    "instrument", "side", "volume", "type", "price", "deviation", "stop_loss_price",
    "take_profit_price", "remove_stop_loss", "remove_take_profit", "order_id",
    "position_id", "comment",
}


def _order(tool: str, args: Mapping[str, Any], mode: OrderMode) -> BrokerOrder:
    base = _base(tool)
    instrument = as_text(args.get("instrument"))
    kind = as_text(args.get("type"))
    price = as_decimal(args.get("price"))
    order_type = {"open_position": "market", "close_position": "market"}.get(base) or (
        kind if kind in ("limit", "stop") else None
    )
    target = None
    if base in ("modify_order", "cancel_order"):
        target = as_text(args.get("order_id"))
    elif base == "set_position_sltp":
        target = as_text(args.get("position_id"))
    position = as_text(args.get("position_id"))
    return BrokerOrder(
        vendor=VENDOR,
        account_ref="",
        mode=mode,
        target_ref=target,
        asset_class="other",
        instrument=OpaqueRef(raw_code=instrument) if instrument else None,
        side=_SIDES.get(str(args.get("side") or "").strip().casefold()),
        qty=as_decimal(args.get("volume")),
        order_type=order_type,
        limit_price=price if order_type == "limit" else None,
        stop_price=price if order_type == "stop" else None,
        note=as_text(args.get("comment")),
        extras={
            "tool": base,
            **({"position_id": position} if position else {}),
            **({"order_id": target} if base in ("modify_order", "cancel_order") and target else {}),
            **_levels(args),
            **extras(args, _CONSUMED),
        },
        raw=dict(args),
    )


def _id_and_kind(base: str, envelope: Mapping[str, Any], request: BrokerOrder | None) -> tuple[str | None, str | None]:
    """The id a later read asks after, and which kind of thing it names."""
    status = str(envelope.get("status") or "")
    operation = as_text(envelope.get("operation_id"))
    if status in ("pending", "unknown"):
        return (operation, "operation") if operation else (None, None)
    if base == "open_position":
        position = as_text(envelope.get("position_id"))
        if position:
            return position, "position"
    elif base in ("place_pending_order", "set_position_sltp", "modify_order", "cancel_order"):
        order = as_text(envelope.get("order_id")) or (
            as_text(request.target_ref) if request and base in ("modify_order", "cancel_order") else None
        )
        if order:
            return order, "order"
    elif base == "close_position":
        # The open that made the position owns its id; a close claims none.
        return None, None
    if status in ("placed", "modified") and operation:
        return operation, "operation"
    return None, None


class ExnessOrderAdapter(OrderAdapter):
    vendor = VENDOR

    def parse_request(self, tool: str, args: Mapping[str, Any]) -> BrokerOrder | None:
        entry = order_tool(VENDOR, tool)
        if entry is None:
            return None
        return _order(tool, dict(args or {}), entry.mode)

    def vendor_outcome(
        self,
        tool: str,
        envelope: dict[str, Any] | None,
        text: str,
        request: BrokerOrder | None,
    ) -> OrderOutcome:
        if envelope is None:
            return OrderOutcome(status=AttemptStatus.UNKNOWN, raw_status=as_text(text))
        raw_status = as_text(envelope.get("status"))
        status = _RESULT.get((raw_status or "").casefold(), AttemptStatus.UNKNOWN)
        base = _base(tool)
        vendor_id, kind = _id_and_kind(base, envelope, request)
        instrument = as_text(envelope.get("instrument")) or (
            request.instrument.raw_code if request and isinstance(request.instrument, OpaqueRef) else None
        )
        failure = None
        if status in (AttemptStatus.REJECTED_BY_VENDOR, AttemptStatus.FAILED, AttemptStatus.UNKNOWN):
            code = as_text(envelope.get("error_code"))
            message = as_text(envelope.get("error_message"))
            if code or message:
                failure = Failure(kind="vendor", code=code, message=message)
        filled = None
        price = None
        if status is AttemptStatus.FILLED:
            filled = as_decimal(envelope.get("filled_volume")) or as_decimal(envelope.get("requested_volume"))
            price = as_decimal(envelope.get("open_price"))
        return OrderOutcome(
            status=status,
            raw_status=raw_status,
            vendor_order_id=vendor_id,
            route={
                **({"kind": kind} if kind else {}),
                **({"instrument": instrument} if instrument else {}),
                **({"operation_id": str(envelope["operation_id"])} if envelope.get("operation_id") else {}),
            },
            filled_qty=filled,
            avg_fill_price=price,
            failure=failure,
            raw=dict(envelope),
        )

    def vendor_error(self, envelope: Mapping[str, Any] | None, text: str) -> Failure | None:
        """None: the server answers Exness's refusals in the result, and its tool
        errors are refusals of its own made before anything was sent."""
        return None

    def status_query(
        self,
        order: BrokerOrder | None,
        *,
        vendor_order_id: str | None = None,
        route: Mapping[str, str] | None = None,
    ) -> StatusQuery | None:
        vendor_id = as_text(vendor_order_id)
        if not vendor_id:
            return None
        kind = (route or {}).get("kind") or "order"
        if kind not in _KINDS:
            return None
        tool = PAPER_STATUS if order is not None and order.mode is OrderMode.PAPER else LIVE_STATUS
        args: dict[str, Any] = {f"{kind}_id": vendor_id}
        instrument = (route or {}).get("instrument")
        if instrument and kind != "operation":
            args["instrument"] = instrument
        sent_by = as_text(order.extras.get("tool")) if order is not None else None
        return StatusQuery(tool, args, carry={"sent_by": sent_by} if sent_by else {})

    def parse_status(self, query: StatusQuery, body: ResultBody) -> list[VendorOrder]:
        envelope, text = body_parts(body)
        if envelope is None or "found" not in envelope:
            raise StatusReadError(text or "no status envelope")
        if not envelope.get("found"):
            return []
        kind = str(envelope.get("kind") or "")
        vendor_id = as_text(envelope.get("id"))
        asked = next((as_text(query.args.get(f"{k}_id")) for k in _KINDS if query.args.get(f"{k}_id")), None)
        if vendor_id is None or (asked is not None and vendor_id != asked):
            raise StatusReadError(f"status read for {asked!r} answered for {vendor_id!r}")
        state = str(envelope.get("state") or "").casefold()
        filled = None
        if kind == "order":
            status = _ORDER_STATES.get(state, AttemptStatus.UNKNOWN)
            order = envelope.get("order") or {}
            if status is AttemptStatus.FILLED:
                filled = as_decimal(order.get("volume"))
        elif kind == "position":
            # A position exists only because its open filled; it closing later
            # does not change what the open did.
            status = AttemptStatus.FILLED
        elif kind == "operation":
            sent_by = query.carry.get("sent_by") or ""
            status = {
                "pending": AttemptStatus.SUBMITTED,
                "confirmed": _CONFIRMED.get(sent_by, AttemptStatus.UNKNOWN),
                "rejected": AttemptStatus.REJECTED_BY_VENDOR,
                "failed": AttemptStatus.FAILED,
            }.get(state, AttemptStatus.UNKNOWN)
        else:
            raise StatusReadError(f"unknown kind {kind!r}")
        failure = None
        operation = envelope.get("operation") or {}
        if status in (AttemptStatus.REJECTED_BY_VENDOR, AttemptStatus.FAILED) and operation:
            failure = Failure(
                kind="vendor",
                code=as_text(operation.get("error_message")),
                message=as_text(operation.get("description")),
            )
        return [
            VendorOrder(
                vendor_order_id=vendor_id,
                outcome=OrderOutcome(
                    status=status,
                    raw_status=state or None,
                    vendor_order_id=vendor_id,
                    route={"kind": kind},
                    filled_qty=filled,
                    failure=failure,
                    raw=dict(envelope),
                ),
            )
        ]

    def match_key(self, order: BrokerOrder | None) -> MatchKey | None:
        """None: every call answers with an id or an operation to read, so a
        call is never found again by its fields alone."""
        return None
