"""A stand-in for the Exness Trader API, for tests and a local trial run.

It checks every request's signature the way Exness documents it (the payload's
fields against the request, then the Ed25519 signature with the key's public
half), so the client is exercised for real, and it keeps a tiny in-memory
account: positions open at a fixed price, pending orders rest until cancelled,
and every operation is confirmed at once. Nothing here is Exness's behaviour
beyond what its spec states; it is a harness, not a simulator.

Run one for a trial: ``python -m brokers.exness_mcp.fake_exness`` prints a key
and serves on 127.0.0.1:8766 (set EXNESS_MCP_ALLOW_INSECURE_GATEWAY=1 on the
MCP server so it accepts an http gateway).
"""

from __future__ import annotations

import base64
import itertools
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from brokers.exness_mcp.signing import body_hash

PRICES = {"EURUSD": "1.08500", "XAUUSD": "2650.10", "BTCUSD": "97000.00"}
DIGITS = {"EURUSD": 5, "XAUUSD": 2, "BTCUSD": 2}


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _err(status: int, code: int, name: str, description: str = "") -> JSONResponse:
    return JSONResponse({"code": code, "error_message": name, "description": description}, status_code=status)


@dataclass
class FakeAccount:
    account_id: str
    api_key: str
    public_key: Ed25519PublicKey
    is_demo: bool = True
    balance: Decimal = Decimal("10000")
    positions: dict[str, dict] = field(default_factory=dict)
    orders: dict[str, dict] = field(default_factory=dict)
    history_orders: list[dict] = field(default_factory=list)
    history_deals: list[dict] = field(default_factory=list)
    operations: dict[str, dict] = field(default_factory=dict)
    idempotency: dict[str, tuple[str, str]] = field(default_factory=dict)


class FakeExness:
    def __init__(self, base_url: str = "http://127.0.0.1:8766"):
        self.base_url = base_url.rstrip("/")
        self.accounts: dict[str, FakeAccount] = {}
        self._ids = itertools.count(1000)
        #: Every signed request seen, for tests to read.
        self.seen: list[tuple[str, str]] = []
        self.app = Starlette(
            routes=[
                Route("/v1/trading/access-point", self.access_point, methods=["GET"]),
                Route("/v1/configuration/accounts/{account}/account", self.account, methods=["GET"]),
                Route("/v1/configuration/accounts/{account}/instruments", self.instruments, methods=["GET"]),
                Route(
                    "/v1/configuration/accounts/{account}/instruments/{instrument}/conditions",
                    self.conditions,
                    methods=["GET"],
                ),
                Route("/v1/trading/accounts/{account}/snapshot", self.snapshot, methods=["GET"]),
                Route("/v1/trading/accounts/{account}/operations/{op}", self.operation, methods=["GET"]),
                Route("/v1/trading/accounts/{account}/positions", self.open_position, methods=["POST"]),
                Route(
                    "/v1/trading/accounts/{account}/positions/{position}",
                    self.close_position,
                    methods=["DELETE"],
                ),
                Route("/v1/trading/accounts/{account}/orders", self.place_order, methods=["POST"]),
                Route(
                    "/v1/trading/accounts/{account}/orders/{order}",
                    self.order_change,
                    methods=["PATCH", "DELETE"],
                ),
                Route("/v1/history/accounts/{account}/orders", self.orders_history, methods=["GET"]),
                Route("/v1/history/accounts/{account}/deals", self.deals_history, methods=["GET"]),
                Route("/v1/market-data/accounts/{account}/candles", self.candles, methods=["GET"]),
            ]
        )

    def add_account(self, account_id: str, *, is_demo: bool = True) -> tuple[str, str]:
        """A new account and its key: answers (api_key, private key as 128 hex)."""
        key = Ed25519PrivateKey.generate()
        seed = key.private_bytes(
            serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption()
        )
        public = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
        api_key = f"exnsk-fake-{account_id}"
        self.accounts[account_id] = FakeAccount(account_id, api_key, key.public_key(), is_demo)
        return api_key, (seed + public).hex()

    def _id(self) -> str:
        return str(next(self._ids))

    # --- signing ----------------------------------------------------------------

    async def _verify(self, request: Request, account_id: str | None) -> tuple[FakeAccount | None, JSONResponse | None, bytes]:
        body = await request.body()
        h = request.headers
        try:
            data = _unb64(h["exn-data"])
            payload = json.loads(data)
            signature = _unb64(h["exn-sign"])
        except (KeyError, ValueError):
            return None, _err(401, 1001, "AUTH_INVALID_SIGNATURE", "missing or malformed signing headers"), body
        path = request.url.path + (f"?{request.url.query}" if request.url.query else "")
        account = next((a for a in self.accounts.values() if a.api_key == payload.get("api_key")), None)
        if account is None or h.get("exn-api-key") != payload.get("api_key"):
            return None, _err(401, 1000, "AUTH_INVALID_API_KEY"), body
        checks = (
            payload.get("method") == request.method,
            payload.get("path") == path,
            payload.get("body_hash") == body_hash(body),
            str(payload.get("timestamp")) == h.get("exn-timestamp"),
            payload.get("sign_version") == 1 and h.get("exn-sign-version") == "1",
            payload.get("idempotency_key") == h.get("exn-idempotency-key", ""),
            request.method == "GET" or bool(payload.get("idempotency_key")),
        )
        if not all(checks):
            return None, _err(401, 1001, "AUTH_INVALID_SIGNATURE", "payload does not match the request"), body
        try:
            account.public_key.verify(signature, data)
        except Exception:  # noqa: BLE001
            return None, _err(401, 1001, "AUTH_INVALID_SIGNATURE"), body
        if account_id is not None and account_id != account.account_id:
            return None, _err(403, 1002, "AUTH_PERMISSION_DENIED"), body
        self.seen.append((request.method, path))
        return account, None, body

    async def _guard(self, request: Request) -> tuple[FakeAccount | None, JSONResponse | None, bytes]:
        return await self._verify(request, request.path_params.get("account"))

    # --- reads -----------------------------------------------------------------

    async def access_point(self, request: Request):
        account, error, _ = await self._verify(request, request.query_params.get("account_id"))
        if error:
            return error
        return JSONResponse({"access_point": self.base_url, "account_id": account.account_id})

    async def account(self, request: Request):
        account, error, _ = await self._guard(request)
        if error:
            return error
        return JSONResponse(
            {
                "account_id": account.account_id,
                "stream_id": "Standard",
                "account_type": "Standard",
                "account_name": "Fake account",
                "create_date": "2026-01-01T00:00:00+00:00",
                "is_demo": account.is_demo,
                "settings": {
                    "currency": "USD",
                    "leverage": "1:500",
                    "account_status": "active",
                    "trade_mode": "enabled",
                    "execution_mode": "market",
                },
            }
        )

    async def instruments(self, request: Request):
        _, error, _ = await self._guard(request)
        return error or JSONResponse({"instruments": sorted(PRICES)})

    async def conditions(self, request: Request):
        _, error, _ = await self._guard(request)
        if error:
            return error
        name = request.path_params["instrument"]
        if name not in PRICES:
            return _err(404, 4000, "MARKET_INSTRUMENT_NOT_FOUND")
        return JSONResponse(
            {"instrument": name, "point_digits": DIGITS[name], "volume_min": "0.01", "volume_max": "200", "volume_step": "0.01"}
        )

    def _state(self, account: FakeAccount) -> dict[str, Any]:
        used = sum((Decimal(p["volume"]) * 100 for p in account.positions.values()), Decimal(0))
        return {"balance": format(account.balance, "f"), "equity": format(account.balance, "f"), "used_margin": format(used, "f")}

    async def snapshot(self, request: Request):
        account, error, _ = await self._guard(request)
        if error:
            return error
        return JSONResponse(
            {
                "orders": list(account.orders.values()),
                "positions": list(account.positions.values()),
                "account_state": self._state(account),
            }
        )

    async def operation(self, request: Request):
        account, error, _ = await self._guard(request)
        if error:
            return error
        op = account.operations.get(request.path_params["op"])
        if op is None:
            return _err(404, 3014, "REQUEST_OPERATION_NOT_FOUND")
        return JSONResponse(op)

    async def orders_history(self, request: Request):
        account, error, _ = await self._guard(request)
        if error:
            return error
        items = [{"event_time": o["update_time"], "order": o} for o in account.history_orders]
        return JSONResponse({"items": items, "has_more": False})

    async def deals_history(self, request: Request):
        account, error, _ = await self._guard(request)
        if error:
            return error
        items = [{"event_time": d["create_time"], "deal": d} for d in account.history_deals]
        return JSONResponse({"items": items, "has_more": False})

    async def candles(self, request: Request):
        _, error, _ = await self._guard(request)
        if error:
            return error
        price = float(PRICES.get(request.query_params.get("instrument", ""), "1"))
        count = abs(int(request.query_params.get("count", "10")))
        return JSONResponse(
            {"candles": [{"time": i, "open": price, "high": price, "low": price, "close": price, "volume": 1} for i in range(count)]}
        )

    # --- mutations ---------------------------------------------------------------

    def _ack(self, account: FakeAccount, key: str, kind: str, payload: dict, run) -> JSONResponse:
        fingerprint = json.dumps([kind, payload], sort_keys=True)
        seen = account.idempotency.get(key)
        if seen is not None:
            if seen[1] != fingerprint:
                return _err(409, 3000, "REQUEST_INVALID", "idempotency key reused with another payload")
            return JSONResponse({"operation_id": seen[0], "client_request_id": key, "status": "accepted"}, status_code=202)
        op_id = self._id()
        account.idempotency[key] = (op_id, fingerprint)
        outcome = run()
        account.operations[op_id] = {
            "operation_id": op_id,
            "client_request_id": key,
            "status": "confirmed" if outcome is None else "rejected",
            **(outcome or {}),
            "created_at": _now(),
            "updated_at": _now(),
        }
        return JSONResponse({"operation_id": op_id, "client_request_id": key, "status": "accepted"}, status_code=202)

    async def open_position(self, request: Request):
        account, error, raw = await self._guard(request)
        if error:
            return error
        body = json.loads(raw)
        instrument = body.get("instrument")
        if instrument not in PRICES:
            return _err(404, 4000, "MARKET_INSTRUMENT_NOT_FOUND")
        if Decimal(body["volume"]) < Decimal("0.01"):
            return _err(422, 5001, "TRADING_RULE_VOLUME_TOO_SMALL")

        def run():
            position_id = self._id()
            account.positions[position_id] = {
                "position_id": position_id,
                "direction": body["side"],
                "instrument": instrument,
                "state": "open",
                "create_time": _now(),
                "volume": body["volume"],
                "initial_volume": body["volume"],
                "open_price": PRICES[instrument],
            }
            account.history_deals.append(
                {"deal_id": self._id(), "type": "open", "create_time": _now(), "position_id": position_id,
                 "direction": body["side"], "instrument": instrument, "volume": body["volume"], "price": PRICES[instrument]}
            )
            levels = {k: body[k] for k in ("stop_loss_price", "take_profit_price") if body.get(k)}
            if levels:
                order_id = self._id()
                account.orders[order_id] = {"order_id": order_id, "order_type": "sltp", "state": "placed",
                                            "position_id": position_id, "create_time": _now(), **levels}
            return None

        return self._ack(account, request.headers["exn-idempotency-key"], "open", body, run)

    async def close_position(self, request: Request):
        account, error, _ = await self._guard(request)
        if error:
            return error
        position_id = request.path_params["position"]
        position = account.positions.get(position_id)
        if position is None:
            return _err(404, 3013, "REQUEST_POSITION_NOT_FOUND")
        volume = request.query_params.get("volume")

        def run():
            closing = Decimal(volume) if volume else Decimal(position["volume"])
            left = Decimal(position["volume"]) - closing
            account.history_deals.append(
                {"deal_id": self._id(), "type": "close", "create_time": _now(), "position_id": position_id,
                 "instrument": position["instrument"], "volume": format(closing, "f"),
                 "price": PRICES[position["instrument"]], "profit": {"amount": "0", "currency": "USD"}}
            )
            if left > 0:
                position["volume"] = format(left, "f")
            else:
                account.positions.pop(position_id)
                for order_id, order in list(account.orders.items()):
                    if order.get("position_id") == position_id:
                        account.orders.pop(order_id)
            return None

        return self._ack(account, request.headers["exn-idempotency-key"], "close", {"p": position_id, "v": volume}, run)

    async def place_order(self, request: Request):
        account, error, raw = await self._guard(request)
        if error:
            return error
        body = json.loads(raw)
        kind = body.get("type")
        if kind == "sltp":
            if body.get("position_id") not in account.positions:
                return _err(404, 3013, "REQUEST_POSITION_NOT_FOUND")
        elif kind not in ("limit", "stop") or body.get("instrument") not in PRICES:
            return _err(400, 3001, "REQUEST_INVALID_PARAMETERS")

        def run():
            order_id = self._id()
            order = {"order_id": order_id, "order_type": kind, "state": "placed", "create_time": _now()}
            if kind == "sltp":
                order.update(position_id=body["position_id"])
            else:
                order.update(direction=body["side"], instrument=body["instrument"], price=body["price"], volume=body["volume"])
            order.update({k: body[k] for k in ("stop_loss_price", "take_profit_price") if body.get(k)})
            account.orders[order_id] = order
            return None

        return self._ack(account, request.headers["exn-idempotency-key"], "order", body, run)

    async def order_change(self, request: Request):
        account, error, raw = await self._guard(request)
        if error:
            return error
        order_id = request.path_params["order"]
        order = account.orders.get(order_id)
        if order is None:
            return _err(404, 3012, "REQUEST_ORDER_NOT_FOUND")
        if request.method == "DELETE":
            def run():
                gone = account.orders.pop(order_id)
                account.history_orders.append({**gone, "state": "cancelled", "update_time": _now()})
                return None

            return self._ack(account, request.headers["exn-idempotency-key"], "cancel", {"o": order_id}, run)
        body = json.loads(raw)

        def run():
            for name in ("price", "stop_loss_price", "take_profit_price"):
                if name in body:
                    if body[name] is None:
                        order.pop(name, None)
                    else:
                        order[name] = body[name]
            order["update_time"] = _now()
            return None

        return self._ack(account, request.headers["exn-idempotency-key"], "modify", {"o": order_id, **body}, run)


def main() -> None:  # pragma: no cover - a manual trial
    import uvicorn

    fake = FakeExness()
    api_key, private_key = fake.add_account("90000001", is_demo=True)
    print("Fake Exness demo account 90000001")
    print("  API key ID :", api_key)
    print("  Private key:", private_key)
    print("  Gateway    :", fake.base_url)
    uvicorn.run(fake.app, host="127.0.0.1", port=8766)


if __name__ == "__main__":  # pragma: no cover
    main()

