"""The Exness trading MCP server: OAuth in front, signed Exness REST behind.

Configuration (environment):

``EXNESS_MCP_PUBLIC_URL``  the https address the server is reached at, with no
                           path (``https://exness-mcp.example.com``); the MCP
                           endpoint is ``<it>/mcp``
``EXNESS_MCP_SECRET_KEY``  a Fernet key the stored Exness keys are encrypted with
``EXNESS_MCP_DB``          the SQLite file (default ``exness_mcp.db``)

A connection is one Exness trading account. The account's own ``is_demo``
decides which order tools it lists: a demo account gets the ``demo_*`` tools,
which the app files as paper trading, and a real one gets the live tools. The
same check runs again on every call, so neither set can reach the other kind of
account whatever a client cached.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit

import httpx
from pydantic import Field

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.settings import AuthSettings, ClientRegistrationOptions, RevocationOptions
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import Tool as MCPTool

from brokers.exness_mcp import trading as t
from brokers.exness_mcp.client import ExnessClient, ExnessError, ExnessUnreachable
from brokers.exness_mcp.connect_page import register_connect_routes
from brokers.exness_mcp.oauth import ExnessAuthProvider
from brokers.exness_mcp.store import Connection, Store

INSTRUCTIONS = (
    "Trades one Exness forex/CFD account (the one the user connected). Volumes are in lots and "
    "must fit the instrument's volume_min/volume_step, and prices may carry at most point_digits "
    "decimals: read get_instrument_conditions before a first order in an instrument. Order tools "
    "answer a settled status (filled, placed, modified, cancelled, rejected, failed, or pending/"
    "unknown when Exness has not said yet); never resend an order whose status is pending or "
    "unknown before checking get_order_status or the positions."
)

#: Order tools by name, live and demo. ``get_order_status`` is a read every
#: account lists; ``demo_get_order_status`` sits with the demo order tools so a
#: connection granted paper trading alone can still settle its own orders.
ORDER_TOOLS = (
    "open_position",
    "place_pending_order",
    "modify_order",
    "cancel_order",
    "close_position",
    "set_position_sltp",
)
DEMO_PREFIX = "demo_"
DEMO_ONLY = tuple(DEMO_PREFIX + name for name in (*ORDER_TOOLS, "get_order_status"))

# Argument types, at module level so the SDK can resolve them from the
# string annotations.
Instrument = Annotated[str, Field(description="Exness instrument name, e.g. EURUSD, XAUUSD, BTCUSD")]
OptionalInstrument = Annotated[str | None, Field(description="Only this instrument")]
Side = Annotated[Literal["buy", "sell"], Field(description="buy or sell")]
Volume = Annotated[str, Field(description="Volume in lots, e.g. '0.01'; a multiple of the instrument's volume_step")]
Price = Annotated[str | None, Field(description="Price, at most the instrument's point_digits decimals")]
OrderId = Annotated[str, Field(description="order_id from get_pending_orders or an order result")]
PositionId = Annotated[str, Field(description="position_id from get_positions or an open_position result")]
StatusOrder = Annotated[str | None, Field(description="A pending or SL/TP order's id")]
StatusPosition = Annotated[str | None, Field(description="A position's id")]
StatusOperation = Annotated[str | None, Field(description="operation_id of an order result still pending")]

_http: httpx.AsyncClient | None = None


def _client_http() -> httpx.AsyncClient:
    global _http
    if _http is None:
        _http = httpx.AsyncClient(timeout=httpx.Timeout(15.0, connect=10.0), follow_redirects=False)
    return _http


class ExnessMCP(MCPServer):
    """Lists the order tools that fit the connected account."""

    store: Store

    async def list_tools(self) -> list[MCPTool]:
        tools = await super().list_tools()
        connection = _current_connection(self.store, required=False)
        if connection is None:
            return tools
        hidden = set(ORDER_TOOLS) if connection.is_demo else set(DEMO_ONLY)
        return [tool for tool in tools if tool.name not in hidden]


def _current_connection(store: Store, *, required: bool = True) -> Connection | None:
    token = get_access_token()
    connection = store.get_connection(token.subject) if token and token.subject else None
    if connection is None and required:
        raise ToolError("This Exness connection is no longer stored here; reconnect Exness in the app.")
    return connection


def _fail(exc: Exception) -> ToolError:
    if isinstance(exc, t.BadRequest):
        return ToolError(str(exc))
    if isinstance(exc, ExnessError):
        hint = {
            "AUTH_INVALID_API_KEY": " The API key was revoked or expired: reconnect Exness with a new key.",
            "AUTH_INVALID_SIGNATURE": " The stored private key no longer matches: reconnect Exness.",
            "AUTH_PERMISSION_DENIED": " The key lacks the scope or the account: check it in Key Management.",
        }.get(exc.name, "")
        return ToolError(f"Exness refused the read: {exc}.{hint}")
    if isinstance(exc, ExnessUnreachable):
        return ToolError("Exness did not answer; try again shortly.")
    return ToolError(f"{type(exc).__name__}")


def build_server(store: Store, public_url: str) -> ExnessMCP:
    public_url = public_url.rstrip("/")
    provider = ExnessAuthProvider(store, public_url)
    server = ExnessMCP(
        name="exness",
        title="Exness",
        instructions=INSTRUCTIONS,
        website_url="https://www.exness.com",
        version="1.0.0",
        auth_server_provider=provider,
        auth=AuthSettings(
            issuer_url=public_url,
            resource_server_url=f"{public_url}/mcp",
            client_registration_options=ClientRegistrationOptions(enabled=True),
            revocation_options=RevocationOptions(enabled=True),
        ),
    )
    server.store = store

    def trading(*, demo: bool | None = None) -> t.Trading:
        connection = _current_connection(store)
        assert connection is not None
        if demo is True and not connection.is_demo:
            raise ToolError(
                "This connection is a real-money account; the demo_* tools only trade demo accounts. "
                "Use the tool without the demo_ prefix."
            )
        if demo is False and connection.is_demo:
            raise ToolError("This connection is a demo account: use the demo_* order tools.")
        try:
            client = ExnessClient(connection.creds, _client_http())
        except ValueError as exc:
            raise ToolError(f"The stored Exness key cannot be used ({exc}); reconnect Exness.") from exc
        return t.Trading(client, is_demo=connection.is_demo)

    async def call(work):
        try:
            return await work
        except ToolError:
            raise
        except Exception as exc:  # noqa: BLE001 - every failure reaches the agent as words
            raise _fail(exc) from exc

    # --- reads ---------------------------------------------------------------

    @server.tool()
    async def get_account() -> dict[str, Any]:
        """The connected Exness account: name, type, currency, leverage, whether it is a demo account, whether trading is enabled, and balance, equity, used and free margin."""
        return await call(trading().account())

    @server.tool()
    async def get_positions(instrument: OptionalInstrument = None) -> dict[str, Any]:
        """Open positions: direction, volume (lots), open price, swap, commission, and the stop loss / take profit set on each (sltp_order_id names that SL/TP order)."""
        return await call(trading().positions(t.instrument_arg(instrument) if instrument else None))

    @server.tool()
    async def get_pending_orders(instrument: OptionalInstrument = None) -> dict[str, Any]:
        """Limit and stop orders still waiting for their price, with their SL/TP."""
        return await call(trading().pending_orders(t.instrument_arg(instrument) if instrument else None))

    @server.tool()
    async def get_order_history(
        days: Annotated[int, Field(ge=1, le=90, description="How far back")] = 7,
        instrument: OptionalInstrument = None,
        state: Annotated[Literal["filled", "cancelled", "rejected"] | None, Field(description="Only orders that ended this way")] = None,
        cursor: Annotated[str | None, Field(description="next_cursor from the previous page")] = None,
    ) -> dict[str, Any]:
        """Orders that ended (filled, cancelled or rejected), oldest first, up to 200 a page."""
        query: dict[str, Any] = {"cursor": cursor, "limit": 200} if cursor else {
            "from": t.iso(datetime.now(UTC) - _days(days)),
            "limit": 200,
            "order_state": state,
            "instrument": t.instrument_arg(instrument) if instrument else None,
        }
        return await call(trading().order_history(**query))

    @server.tool()
    async def get_deal_history(
        days: Annotated[int, Field(ge=1, le=90, description="How far back")] = 7,
        instrument: OptionalInstrument = None,
        deal_type: Annotated[str | None, Field(description="open, close, balance, swap_fee, admin_fee, dividend, ...")] = None,
        cursor: Annotated[str | None, Field(description="next_cursor from the previous page")] = None,
    ) -> dict[str, Any]:
        """Executed deals with their price, volume and realized profit, plus balance operations, oldest first, up to 200 a page."""
        query: dict[str, Any] = {"cursor": cursor, "limit": 200} if cursor else {
            "from": t.iso(datetime.now(UTC) - _days(days)),
            "limit": 200,
            "deal_type": t.choice_arg(deal_type, t.DEAL_TYPES, "deal_type") if deal_type else None,
            "instrument": t.instrument_arg(instrument) if instrument else None,
        }
        return await call(trading().deal_history(**query))

    @server.tool()
    async def get_instruments(
        search: Annotated[str | None, Field(description="Only names containing this, e.g. USD or XAU")] = None,
    ) -> dict[str, Any]:
        """Instrument names this account can trade (forex, metals, energies, crypto)."""
        return await call(trading().instruments(search))

    @server.tool()
    async def get_instrument_conditions(instrument: Instrument) -> dict[str, Any]:
        """One instrument's trading rules: volume_min / volume_max / volume_step in lots, point_digits, contract_size, margin, swaps, commission, sessions and the order types it allows."""
        return await call(trading().instrument_conditions(t.instrument_arg(instrument)))

    @server.tool()
    async def get_candles(
        instrument: Instrument,
        timeframe: Annotated[str, Field(description="S1 S5 S15 M1 M3 M5 M10 M15 M30 H1 H2 H4 D1 W1 MN")] = "H1",
        count: Annotated[int, Field(ge=1, le=1000)] = 100,
        price_type: Annotated[Literal["bid", "ask", "both"], Field(description="Which side's prices")] = "bid",
    ) -> dict[str, Any]:
        """The latest OHLC candles up to now, oldest first. The last M1 close is the current price."""
        return await call(
            trading().candles(
                t.instrument_arg(instrument),
                t.choice_arg(timeframe, t.TIMEFRAMES, "timeframe"),
                count,
                price_type,
                None,
            )
        )

    async def order_status(demo: bool | None, order_id, position_id, operation_id, instrument):
        named = [v for v in (order_id, position_id, operation_id) if v]
        if len(named) != 1:
            raise ToolError("name exactly one of order_id, position_id or operation_id")
        return await call(
            trading(demo=demo).order_status(
                order_id=t.id_arg(order_id, "order_id") if order_id else None,
                position_id=t.id_arg(position_id, "position_id") if position_id else None,
                operation_id=t.id_arg(operation_id, "operation_id") if operation_id else None,
                instrument=t.instrument_arg(instrument) if instrument else None,
            )
        )

    async def get_order_status(
        order_id: StatusOrder = None,
        position_id: StatusPosition = None,
        operation_id: StatusOperation = None,
        instrument: OptionalInstrument = None,
    ) -> dict[str, Any]:
        """Where one order, position or order operation stands now: an order placed, filled, cancelled or rejected; a position open or closed; an operation pending, confirmed, rejected or failed. Name exactly one id."""
        return await order_status(None, order_id, position_id, operation_id, instrument)

    async def demo_get_order_status(
        order_id: StatusOrder = None,
        position_id: StatusPosition = None,
        operation_id: StatusOperation = None,
        instrument: OptionalInstrument = None,
    ) -> dict[str, Any]:
        return await order_status(True, order_id, position_id, operation_id, instrument)

    server.add_tool(get_order_status)
    server.add_tool(
        demo_get_order_status,
        name="demo_get_order_status",
        description=get_order_status.__doc__,
    )

    # --- orders: one implementation, registered live and demo ---------------------

    def order_tools(demo: bool):
        async def open_position(
            instrument: Instrument,
            side: Side,
            volume: Volume,
            stop_loss_price: Price = None,
            take_profit_price: Price = None,
            price: Annotated[str | None, Field(description="Only for instruments with instant execution: the price to fill at")] = None,
            deviation: Annotated[str | None, Field(description="With price: how many points the fill may differ by")] = None,
            comment: Annotated[str | None, Field(max_length=31)] = None,
        ) -> dict[str, Any]:
            body: dict[str, Any] = {
                "instrument": t.instrument_arg(instrument),
                "side": t.choice_arg(side, t.SIDES, "side"),
                "volume": t.decimal_arg(volume, "volume"),
            }
            for name, value in (
                ("price", price),
                ("deviation", deviation),
                ("stop_loss_price", stop_loss_price),
                ("take_profit_price", take_profit_price),
            ):
                if value is not None:
                    body[name] = t.decimal_arg(value, name, allow_zero=name == "deviation")
            if comment:
                body["comment"] = comment
            return await call(trading(demo=demo).open_position(body))

        async def place_pending_order(
            instrument: Instrument,
            side: Side,
            type: Annotated[Literal["limit", "stop"], Field(description="limit: buy below / sell above the market; stop: buy above / sell below it")],
            volume: Volume,
            price: Annotated[str, Field(description="The price the order waits for")],
            stop_loss_price: Price = None,
            take_profit_price: Price = None,
            comment: Annotated[str | None, Field(max_length=31)] = None,
        ) -> dict[str, Any]:
            body: dict[str, Any] = {
                "instrument": t.instrument_arg(instrument),
                "side": t.choice_arg(side, t.SIDES, "side"),
                "type": t.choice_arg(type, t.PENDING_TYPES, "type"),
                "volume": t.decimal_arg(volume, "volume"),
                "price": t.decimal_arg(price, "price"),
            }
            if stop_loss_price is not None:
                body["stop_loss_price"] = t.decimal_arg(stop_loss_price, "stop_loss_price")
            if take_profit_price is not None:
                body["take_profit_price"] = t.decimal_arg(take_profit_price, "take_profit_price")
            if comment:
                body["comment"] = comment
            return await call(trading(demo=demo).place_pending_order(body))

        async def modify_order(
            order_id: OrderId,
            price: Annotated[str | None, Field(description="New price the order waits for")] = None,
            stop_loss_price: Price = None,
            take_profit_price: Price = None,
            remove_stop_loss: bool = False,
            remove_take_profit: bool = False,
        ) -> dict[str, Any]:
            body = _levels(stop_loss_price, take_profit_price, remove_stop_loss, remove_take_profit)
            if price is not None:
                body["price"] = t.decimal_arg(price, "price")
            if not body:
                raise ToolError("give a new price, stop_loss_price or take_profit_price")
            return await call(trading(demo=demo).modify_order(t.id_arg(order_id, "order_id"), body))

        async def cancel_order(order_id: OrderId) -> dict[str, Any]:
            return await call(trading(demo=demo).cancel_order(t.id_arg(order_id, "order_id")))

        async def close_position(
            position_id: PositionId,
            volume: Annotated[str | None, Field(description="Lots to close; omit to close the whole position")] = None,
        ) -> dict[str, Any]:
            return await call(
                trading(demo=demo).close_position(
                    t.id_arg(position_id, "position_id"),
                    t.decimal_arg(volume, "volume") if volume is not None else None,
                )
            )

        async def set_position_sltp(
            position_id: PositionId,
            stop_loss_price: Price = None,
            take_profit_price: Price = None,
            remove_stop_loss: bool = False,
            remove_take_profit: bool = False,
        ) -> dict[str, Any]:
            levels = _levels(stop_loss_price, take_profit_price, remove_stop_loss, remove_take_profit)
            if not levels:
                raise ToolError("give a stop_loss_price or take_profit_price, or remove one")
            return await call(
                trading(demo=demo).set_position_sltp(t.id_arg(position_id, "position_id"), levels)
            )

        return {
            "open_position": (open_position, "Open a position at market. Answers status filled with position_id, open_price and filled_volume, or rejected with Exness's error code."),
            "place_pending_order": (place_pending_order, "Place a limit or stop order that waits for its price. Answers status placed with order_id, or rejected."),
            "modify_order": (modify_order, "Move a pending order's price or change its stop loss / take profit. remove_* clears one."),
            "cancel_order": (cancel_order, "Cancel a pending order or a position's SL/TP order."),
            "close_position": (close_position, "Close an open position at market, whole or part. Answers status filled with remaining_volume."),
            "set_position_sltp": (set_position_sltp, "Set, move or remove the stop loss and take profit on an open position. Answers status placed with the SL/TP order_id."),
        }

    for name, (fn, doc) in order_tools(demo=False).items():
        server.add_tool(fn, name=name, description=doc + " Real money.")
    for name, (fn, doc) in order_tools(demo=True).items():
        server.add_tool(fn, name=DEMO_PREFIX + name, description=doc + " Demo account: no real money.")

    register_connect_routes(server, store, provider, _client_http)
    return server


def _days(days: int) -> timedelta:
    return timedelta(days=max(1, min(int(days), 90)))


def _levels(
    stop_loss_price: str | None,
    take_profit_price: str | None,
    remove_stop_loss: bool,
    remove_take_profit: bool,
) -> dict[str, str | None]:
    levels: dict[str, str | None] = {}
    if remove_stop_loss:
        levels["stop_loss_price"] = None
    elif stop_loss_price is not None:
        levels["stop_loss_price"] = t.decimal_arg(stop_loss_price, "stop_loss_price")
    if remove_take_profit:
        levels["take_profit_price"] = None
    elif take_profit_price is not None:
        levels["take_profit_price"] = t.decimal_arg(take_profit_price, "take_profit_price")
    return levels


def build_app(public_url: str | None = None, secret_key: str | None = None, db_path: str | None = None):
    """The ASGI app, from arguments or the environment."""
    public_url = (public_url or os.getenv("EXNESS_MCP_PUBLIC_URL", "")).strip().rstrip("/")
    secret_key = (secret_key or os.getenv("EXNESS_MCP_SECRET_KEY", "")).strip()
    db_path = db_path or os.getenv("EXNESS_MCP_DB", "exness_mcp.db")
    if not public_url:
        raise SystemExit("EXNESS_MCP_PUBLIC_URL is not set (the https address this server is reached at)")
    if not secret_key:
        raise SystemExit("EXNESS_MCP_SECRET_KEY is not set (a Fernet key for the stored Exness keys)")
    server = build_server(Store(db_path, secret_key), public_url)
    host = urlsplit(public_url).netloc
    return server.streamable_http_app(
        stateless_http=True,
        json_response=True,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=[host, "127.0.0.1:*", "localhost:*"],
            allowed_origins=[public_url, "http://127.0.0.1:*", "http://localhost:*"],
        ),
    )
