"""The order tools against a signature-checking stand-in for Exness."""

from __future__ import annotations

import httpx
import pytest

from brokers.exness_mcp import trading as t
from brokers.exness_mcp.client import Credentials, ExnessClient
from brokers.exness_mcp.fake_exness import FakeExness

GATEWAY = "http://127.0.0.1:8766"


@pytest.fixture(autouse=True)
def _insecure_gateway(monkeypatch):
    monkeypatch.setenv("EXNESS_MCP_ALLOW_INSECURE_GATEWAY", "1")
    monkeypatch.setattr(t, "_POLL_STEPS_S", (0.0,))


class _DropOnceAfterSending(httpx.AsyncBaseTransport):
    """Delivers the next mutating request, then loses its answer."""

    def __init__(self, inner: httpx.AsyncBaseTransport):
        self.inner = inner
        self.armed = False

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await self.inner.handle_async_request(request)
        if self.armed and request.method != "GET":
            self.armed = False
            raise httpx.ReadError("connection reset", request=request)
        return response


def _trading(fake: FakeExness, account_id="90000001", *, is_demo=True, transport=None):
    api_key, private_key = fake.add_account(account_id, is_demo=is_demo)
    http = httpx.AsyncClient(transport=transport or httpx.ASGITransport(app=fake.app))
    client = ExnessClient(
        Credentials(api_key=api_key, private_key=private_key, account_id=account_id, gateway=GATEWAY), http
    )
    return t.Trading(client, is_demo=is_demo)


@pytest.mark.asyncio
async def test_a_market_open_names_the_position_it_made():
    fake = FakeExness(GATEWAY)
    trading = _trading(fake)
    result = await trading.open_position({"instrument": "EURUSD", "side": "buy", "volume": "0.10"})
    assert result["status"] == "filled"
    assert result["operation_status"] == "confirmed"
    assert result["position_id"] in fake.accounts["90000001"].positions
    assert result["open_price"] == "1.08500"
    assert result["filled_volume"] == "0.10"
    assert result["demo"] is True


@pytest.mark.asyncio
async def test_a_refusal_before_the_ack_is_rejected_with_the_vendor_code():
    fake = FakeExness(GATEWAY)
    trading = _trading(fake)
    result = await trading.open_position({"instrument": "EURUSD", "side": "buy", "volume": "0.001"})
    assert result["status"] == "rejected"
    assert result["error_code"] == "TRADING_RULE_VOLUME_TOO_SMALL"
    assert not fake.accounts["90000001"].positions


@pytest.mark.asyncio
async def test_a_lost_answer_is_resent_under_the_same_key_and_runs_once():
    fake = FakeExness(GATEWAY)
    transport = _DropOnceAfterSending(httpx.ASGITransport(app=fake.app))
    trading = _trading(fake, transport=transport)
    transport.armed = True
    result = await trading.open_position({"instrument": "XAUUSD", "side": "sell", "volume": "0.01"})
    assert result["status"] == "filled"
    assert len(fake.accounts["90000001"].positions) == 1
    posts = [p for m, p in fake.seen if m == "POST"]
    assert len(posts) == 2  # the first send and its resend, one execution


@pytest.mark.asyncio
async def test_pending_order_lifecycle_and_status_reads():
    fake = FakeExness(GATEWAY)
    trading = _trading(fake)
    placed = await trading.place_pending_order(
        {"instrument": "EURUSD", "side": "buy", "type": "limit", "volume": "0.20", "price": "1.07000"}
    )
    assert placed["status"] == "placed"
    order_id = placed["order_id"]
    assert (await trading.order_status(order_id=order_id))["state"] == "placed"

    moved = await trading.modify_order(order_id, {"price": "1.06500", "stop_loss_price": "1.06000"})
    assert moved["status"] == "modified"
    assert fake.accounts["90000001"].orders[order_id]["price"] == "1.06500"

    cancelled = await trading.cancel_order(order_id)
    assert cancelled["status"] == "cancelled"
    after = await trading.order_status(order_id=order_id)
    assert after["found"] is True and after["state"] == "cancelled"
    assert (await trading.order_status(order_id="424242"))["found"] is False


@pytest.mark.asyncio
async def test_close_part_then_all_of_a_position():
    fake = FakeExness(GATEWAY)
    trading = _trading(fake)
    opened = await trading.open_position({"instrument": "EURUSD", "side": "buy", "volume": "0.30"})
    position_id = opened["position_id"]
    part = await trading.close_position(position_id, "0.10")
    assert part["status"] == "filled" and part["remaining_volume"] == "0.20"
    assert (await trading.order_status(position_id=position_id))["state"] == "open"
    rest = await trading.close_position(position_id, None)
    assert rest["status"] == "filled" and rest["remaining_volume"] == "0"
    assert (await trading.order_status(position_id=position_id))["state"] == "closed"
    gone = await trading.close_position(position_id, None)
    assert gone["status"] == "rejected" and gone["error_code"] == "REQUEST_POSITION_NOT_FOUND"


@pytest.mark.asyncio
async def test_sltp_is_placed_then_moved_then_shown_on_the_position():
    fake = FakeExness(GATEWAY)
    trading = _trading(fake)
    position_id = (await trading.open_position({"instrument": "XAUUSD", "side": "buy", "volume": "0.01"}))[
        "position_id"
    ]
    first = await trading.set_position_sltp(position_id, {"stop_loss_price": "2600.00"})
    assert first["status"] == "placed" and first["order_id"]
    second = await trading.set_position_sltp(
        position_id, {"stop_loss_price": None, "take_profit_price": "2700.00"}
    )
    assert second["status"] == "placed" and second["order_id"] == first["order_id"]
    (row,) = (await trading.positions())["positions"]
    assert row["sltp_order_id"] == first["order_id"]
    assert row["take_profit_price"] == "2700.00"
    assert row.get("stop_loss_price") is None


@pytest.mark.asyncio
async def test_an_operation_is_read_by_its_id():
    fake = FakeExness(GATEWAY)
    trading = _trading(fake)
    result = await trading.open_position({"instrument": "EURUSD", "side": "sell", "volume": "0.01"})
    read = await trading.order_status(operation_id=result["operation_id"])
    assert read["state"] == "confirmed"
    assert (await trading.order_status(operation_id="999999"))["found"] is False


@pytest.mark.asyncio
async def test_account_reads_free_margin():
    fake = FakeExness(GATEWAY)
    trading = _trading(fake, is_demo=False)
    await trading.open_position({"instrument": "EURUSD", "side": "buy", "volume": "1"})
    account = await trading.account()
    assert account["account"]["is_demo"] is False
    assert account["account_state"]["free_margin"] == "9900"
    assert account["open_positions"] == 1


@pytest.mark.parametrize(
    ("value", "ok"),
    [("0.01", "0.01"), (" 1.50 ", "1.5"), ("2", "2")],
)
def test_decimals_go_out_plain(value, ok):
    assert t.decimal_arg(value, "volume") == ok


@pytest.mark.parametrize("value", ["0", "-1", "abc", "nan", "inf"])
def test_bad_decimals_are_caught_before_sending(value):
    with pytest.raises(t.BadRequest):
        t.decimal_arg(value, "volume")
