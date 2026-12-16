"""What each tool does at Exness, apart from how it is served.

A mutating call at Exness answers only "accepted" with an ``operation_id``;
the outcome arrives later. So every order tool here follows the operation until
it settles (or a short wait runs out) and reads the account before and after,
which is how it names the position or order the call made: the operation
record carries no entity id. A tool therefore answers with a settled
``status`` the agent and the app's order ledger can act on:

``filled``     a market open or a close executed
``placed``     a pending (limit, stop or SL/TP) order is resting
``modified``   a pending order took its new price levels
``cancelled``  a pending order is gone
``rejected``   Exness refused it; nothing happened
``failed``     Exness accepted it and then could not process it
``pending``    still processing when the wait ran out: read it again with
               ``get_order_status(operation_id=...)``
``unknown``    no answer from Exness; it may or may not have run
"""

from __future__ import annotations

import asyncio
import re
import time
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from brokers.exness_mcp.client import ExnessClient, ExnessError, ExnessUnreachable

#: How long an order tool follows its operation before answering ``pending``.
SETTLE_WAIT_S = 10.0
_POLL_STEPS_S = (0.15, 0.25, 0.4, 0.6, 0.8, 1.0)

_INSTRUMENT = re.compile(r"[A-Za-z0-9._-]{1,11}")
_ID = re.compile(r"[0-9]{1,20}")
SIDES = ("buy", "sell")
PENDING_TYPES = ("limit", "stop")
TIMEFRAMES = (
    "S1", "S5", "S15", "M1", "M3", "M5", "M10", "M15", "M30", "H1", "H2", "H4", "D1", "W1", "MN",
)
ORDER_STATES = ("filled", "cancelled", "rejected")
DEAL_TYPES = (
    "open", "close", "balance", "null_compensation", "admin_fee", "swap_fee", "dividend",
    "exness_dollar",
)


class BadRequest(ValueError):
    """An argument Exness would refuse, caught before anything is sent."""


def instrument_arg(value: str) -> str:
    value = (value or "").strip()
    if not _INSTRUMENT.fullmatch(value):
        raise BadRequest(f"instrument {value!r} is not an Exness instrument name (e.g. EURUSD, XAUUSD)")
    return value


def id_arg(value: Any, what: str) -> str:
    text = str(value if value is not None else "").strip()
    if not _ID.fullmatch(text):
        raise BadRequest(f"{what} must be the numeric id Exness gave it")
    return text


def decimal_arg(value: Any, what: str, *, allow_zero: bool = False) -> str:
    """A positive decimal as the plain string Exness takes."""
    try:
        number = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        raise BadRequest(f"{what} must be a number") from None
    if not number.is_finite() or number < 0 or (number == 0 and not allow_zero):
        raise BadRequest(f"{what} must be greater than 0")
    return format(number.normalize(), "f")


def choice_arg(value: str, allowed: tuple[str, ...], what: str) -> str:
    text = (value or "").strip().lower()
    for option in allowed:
        if text == option.lower():
            return option
    raise BadRequest(f"{what} must be one of: {', '.join(allowed)}")


def iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_request_key() -> str:
    return "la-" + uuid.uuid4().hex


def _refusal(exc: ExnessError) -> dict[str, Any]:
    return {
        "status": "rejected",
        "error_code": exc.name,
        "error_number": exc.code,
        "http_status": exc.status,
        "error_message": exc.description,
        **({"retry_after_s": exc.retry_after} if exc.retry_after else {}),
    }


async def settle(client: ExnessClient, operation_id: str) -> dict[str, Any]:
    """The operation once it settles, or its last state when the wait runs out."""
    deadline = time.monotonic() + SETTLE_WAIT_S
    last: dict[str, Any] = {"operation_id": operation_id, "status": "pending"}
    step = 0
    while True:
        try:
            last = await client.operation(operation_id)
        except ExnessError as exc:
            # Accepted a moment ago and not yet readable is still pending.
            if exc.status != 404:
                raise
        if str(last.get("status")) in ("confirmed", "rejected", "failed"):
            return last
        if time.monotonic() >= deadline:
            return last
        await asyncio.sleep(_POLL_STEPS_S[min(step, len(_POLL_STEPS_S) - 1)])
        step += 1


def _op_fields(op: dict[str, Any]) -> dict[str, Any]:
    return {
        "operation_id": op.get("operation_id"),
        "operation_status": op.get("status"),
        **({"error_code": op.get("error_message")} if op.get("error_message") else {}),
        **({"error_number": op.get("error_code")} if op.get("error_code") is not None else {}),
        **({"error_message": op.get("description")} if op.get("description") else {}),
    }


def _settled_status(op: dict[str, Any], on_confirm: str) -> str:
    return {
        "confirmed": on_confirm,
        "rejected": "rejected",
        "failed": "failed",
    }.get(str(op.get("status")), "pending")


class Trading:
    """One connected account's tools."""

    def __init__(self, client: ExnessClient, *, is_demo: bool):
        self.client = client
        self.is_demo = is_demo

    def _stamp(self, result: dict[str, Any]) -> dict[str, Any]:
        return {"account_id": self.client.account_id, "demo": self.is_demo, **result}

    async def _mutate(self, send, on_confirm: str) -> tuple[dict[str, Any], dict[str, Any] | None]:
        """Send one mutation and follow it. Answers the result and the settled operation."""
        key = new_request_key()
        try:
            ack = await send(key)
        except ExnessError as exc:
            return self._stamp({**_refusal(exc), "request_key": key}), None
        except ExnessUnreachable:
            return self._stamp(
                {
                    "status": "unknown",
                    "request_key": key,
                    "error_message": "Exness did not answer; the request may or may not have run. "
                    "Check get_positions / get_pending_orders before trying again.",
                }
            ), None
        operation_id = str(ack.get("operation_id") or "")
        if not operation_id:
            return self._stamp({"status": "unknown", "request_key": key, "ack": ack}), None
        try:
            op = await settle(self.client, operation_id)
        except (ExnessError, ExnessUnreachable):
            # Accepted, so it may well run: this is pending, never a failure
            # that would read as "nothing was sent".
            op = {"operation_id": operation_id, "status": "pending"}
        return self._stamp(
            {"status": _settled_status(op, on_confirm), "request_key": key, **_op_fields(op)}
        ), op

    async def _after(self) -> dict[str, Any]:
        """The account once an order settled; empty when it cannot be read, which
        costs the result its ids, never its status."""
        try:
            return await self.client.snapshot()
        except (ExnessError, ExnessUnreachable):
            return {}

    # --- reads -----------------------------------------------------------------

    async def account(self) -> dict[str, Any]:
        details, snap = await asyncio.gather(self.client.account_details(), self.client.snapshot())
        state = dict(snap.get("account_state") or {})
        try:
            equity = Decimal(str(state.get("equity")))
            used = Decimal(str(state.get("used_margin")))
            state["free_margin"] = format(equity - used, "f")
            if used > 0:
                state["margin_level_pct"] = format((equity / used * 100).quantize(Decimal("0.01")), "f")
        except (InvalidOperation, ValueError, TypeError):
            pass
        return self._stamp(
            {
                "account": details,
                "account_state": state,
                "open_positions": len(snap.get("positions") or []),
                "active_orders": len(snap.get("orders") or []),
            }
        )

    async def positions(self, instrument: str | None = None) -> dict[str, Any]:
        snap = await self.client.snapshot()
        protection: dict[str, dict[str, Any]] = {}
        for order in snap.get("orders") or []:
            if order.get("order_type") == "sltp" and order.get("position_id"):
                protection[str(order["position_id"])] = {
                    "sltp_order_id": order.get("order_id"),
                    "stop_loss_price": order.get("stop_loss_price"),
                    "take_profit_price": order.get("take_profit_price"),
                }
        rows = [
            {**p, **protection.get(str(p.get("position_id")), {})}
            for p in snap.get("positions") or []
            if not instrument or p.get("instrument") == instrument
        ]
        return self._stamp({"positions": rows, "account_state": snap.get("account_state")})

    async def pending_orders(self, instrument: str | None = None) -> dict[str, Any]:
        snap = await self.client.snapshot()
        rows = [
            o
            for o in snap.get("orders") or []
            if o.get("order_type") in PENDING_TYPES
            and (not instrument or o.get("instrument") == instrument)
        ]
        return self._stamp({"orders": rows})

    async def order_history(self, **query: Any) -> dict[str, Any]:
        return self._stamp(await self.client.orders_history(**query))

    async def deal_history(self, **query: Any) -> dict[str, Any]:
        return self._stamp(await self.client.deals_history(**query))

    async def instruments(self, search: str | None = None) -> dict[str, Any]:
        names = list((await self.client.instruments()).get("instruments") or [])
        if search:
            needle = search.strip().upper()
            names = [n for n in names if needle in str(n).upper()]
        return self._stamp({"instruments": names, "count": len(names)})

    async def instrument_conditions(self, instrument: str) -> dict[str, Any]:
        return self._stamp(await self.client.instrument_conditions(instrument))

    async def candles(
        self, instrument: str, timeframe: str, count: int, price_type: str, end: datetime | None
    ) -> dict[str, Any]:
        data = await self.client.candles(
            instrument=instrument,
            timeframe=timeframe,
            **{"from": iso(end or datetime.now(UTC))},
            count=-count,
            price_type=price_type,
        )
        return self._stamp({"instrument": instrument, "timeframe": timeframe, **data})

    # --- the status read the app settles orders with ------------------------------

    async def order_status(
        self,
        *,
        order_id: str | None = None,
        position_id: str | None = None,
        operation_id: str | None = None,
        instrument: str | None = None,
        lookback_days: int = 30,
    ) -> dict[str, Any]:
        if operation_id:
            try:
                op = await self.client.operation(operation_id)
            except ExnessError as exc:
                if exc.status == 404:
                    return self._stamp({"found": False, "kind": "operation", "id": operation_id})
                raise
            return self._stamp({"found": True, "kind": "operation", "id": operation_id, "state": op.get("status"), "operation": op})
        snap = await self.client.snapshot()
        if order_id:
            for order in snap.get("orders") or []:
                if str(order.get("order_id")) == order_id:
                    return self._stamp({"found": True, "kind": "order", "id": order_id, "state": order.get("state"), "order": order})
            found = await self._history_find(
                "orders", "order", "order_id", order_id, instrument, lookback_days
            )
            if found is not None:
                return self._stamp({"found": True, "kind": "order", "id": order_id, "state": found.get("state"), "order": found})
            return self._stamp({"found": False, "kind": "order", "id": order_id})
        if position_id:
            for position in snap.get("positions") or []:
                if str(position.get("position_id")) == position_id:
                    return self._stamp({"found": True, "kind": "position", "id": position_id, "state": "open", "position": position})
            closing = await self._history_find(
                "deals", "deal", "position_id", position_id, instrument, lookback_days,
                want=lambda d: d.get("type") == "close",
            )
            if closing is not None:
                return self._stamp({"found": True, "kind": "position", "id": position_id, "state": "closed", "deal": closing})
            return self._stamp({"found": False, "kind": "position", "id": position_id})
        raise BadRequest("name one of order_id, position_id or operation_id")

    async def _history_find(
        self, book, item_key, id_key, wanted, instrument, lookback_days, *, want=None, max_pages=10
    ) -> dict[str, Any] | None:
        read = self.client.orders_history if book == "orders" else self.client.deals_history
        query: dict[str, Any] = {
            "from": iso(datetime.now(UTC) - timedelta(days=max(1, min(lookback_days, 90)))),
            "limit": 200,
            "instrument": instrument,
        }
        found = None
        for _ in range(max_pages):
            page = await read(**query)
            for item in page.get("items") or []:
                entry = item.get(item_key) or {}
                if str(entry.get(id_key)) == wanted and (want is None or want(entry)):
                    # Later events for the same id win: history is oldest first.
                    found = entry
            cursor = page.get("next_cursor")
            if not page.get("has_more") or not cursor:
                break
            query = {"cursor": cursor, "limit": 200}
        return found

    # --- orders ----------------------------------------------------------------

    async def open_position(self, body: dict[str, Any]) -> dict[str, Any]:
        before = await self.client.snapshot()
        known = {str(p.get("position_id")) for p in before.get("positions") or []}
        result, op = await self._mutate(
            lambda key: self.client.open_position(body, key), on_confirm="filled"
        )
        result["request"] = body
        if result["status"] == "filled":
            after = await self._after()
            made = [
                p
                for p in after.get("positions") or []
                if str(p.get("position_id")) not in known
                and p.get("instrument") == body["instrument"]
                and p.get("direction") == body["side"]
            ]
            if made:
                newest = max(made, key=lambda p: str(p.get("create_time") or ""))
                result.update(
                    position_id=newest.get("position_id"),
                    open_price=newest.get("open_price"),
                    filled_volume=newest.get("volume"),
                    position=newest,
                )
        return result

    async def place_pending_order(self, body: dict[str, Any]) -> dict[str, Any]:
        before = await self.client.snapshot()
        known = {str(o.get("order_id")) for o in before.get("orders") or []}
        result, _ = await self._mutate(
            lambda key: self.client.place_pending_order(body, key), on_confirm="placed"
        )
        result["request"] = body
        if result["status"] == "placed":
            after = await self._after()
            made = [
                o
                for o in after.get("orders") or []
                if str(o.get("order_id")) not in known and o.get("order_type") == body.get("type")
                and (body.get("type") == "sltp" or o.get("instrument") == body.get("instrument"))
            ]
            if made:
                newest = max(made, key=lambda o: str(o.get("create_time") or ""))
                result.update(order_id=newest.get("order_id"), order=newest)
        return result

    async def modify_order(self, order_id: str, body: dict[str, Any]) -> dict[str, Any]:
        result, _ = await self._mutate(
            lambda key: self.client.modify_order(order_id, body, key), on_confirm="modified"
        )
        result.update(order_id=order_id, request=body)
        return result

    async def cancel_order(self, order_id: str) -> dict[str, Any]:
        result, _ = await self._mutate(
            lambda key: self.client.cancel_order(order_id, key), on_confirm="cancelled"
        )
        result["order_id"] = order_id
        return result

    async def close_position(self, position_id: str, volume: str | None) -> dict[str, Any]:
        before = await self.client.snapshot()
        held = next(
            (p for p in before.get("positions") or [] if str(p.get("position_id")) == position_id),
            None,
        )
        if held is None:
            return self._stamp(
                {
                    "status": "rejected",
                    "error_code": "REQUEST_POSITION_NOT_FOUND",
                    "error_message": f"no open position {position_id}",
                    "position_id": position_id,
                }
            )
        result, _ = await self._mutate(
            lambda key: self.client.close_position(position_id, key, volume=volume),
            on_confirm="filled",
        )
        result.update(
            position_id=position_id,
            instrument=held.get("instrument"),
            position_direction=held.get("direction"),
            requested_volume=volume or held.get("volume"),
        )
        if result["status"] == "filled":
            after = await self._after()
            left = next(
                (p for p in after.get("positions") or [] if str(p.get("position_id")) == position_id),
                None,
            )
            if after:
                result["remaining_volume"] = left.get("volume") if left else "0"
        return result

    async def set_position_sltp(
        self, position_id: str, levels: dict[str, str | None]
    ) -> dict[str, Any]:
        """Change the SL/TP order on a position, or place one where it has none."""
        snap = await self.client.snapshot()
        if not any(str(p.get("position_id")) == position_id for p in snap.get("positions") or []):
            return self._stamp(
                {
                    "status": "rejected",
                    "error_code": "REQUEST_POSITION_NOT_FOUND",
                    "error_message": f"no open position {position_id}",
                    "position_id": position_id,
                }
            )
        existing = next(
            (
                o
                for o in snap.get("orders") or []
                if o.get("order_type") == "sltp" and str(o.get("position_id")) == position_id
            ),
            None,
        )
        if existing is not None:
            result = await self.modify_order(str(existing.get("order_id")), levels)
            result["status"] = "placed" if result["status"] == "modified" else result["status"]
        else:
            body = {"type": "sltp", "position_id": position_id}
            body.update({k: v for k, v in levels.items() if v is not None})
            if len(body) == 2:
                raise BadRequest("the position has no SL/TP to remove; give a price to set")
            result = await self.place_pending_order(body)
        result["position_id"] = position_id
        return result
