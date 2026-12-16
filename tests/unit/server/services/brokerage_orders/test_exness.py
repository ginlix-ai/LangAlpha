"""The Exness adapter, read against what the Exness server actually answers.

The envelopes come from ``brokers.exness_mcp`` running against its
signature-checking stand-in, so a change to either side's shape fails here.
"""

from __future__ import annotations

import json
import httpx
import pytest

from brokers.exness_mcp import trading as t
from brokers.exness_mcp.client import Credentials, ExnessClient
from brokers.exness_mcp.fake_exness import FakeExness
from src.server.services import brokerages
from src.server.services.brokerage_orders import adapter_for
from src.server.services.brokerage_orders.base import StatusQuery, StatusReadError
from src.server.services.brokerage_orders.exness import (
    LIVE_STATUS,
    PAPER_STATUS,
    ExnessOrderAdapter,
)
from src.server.services.brokerage_orders.models import AttemptStatus, OpaqueRef, OrderMode

GATEWAY = "http://127.0.0.1:8766"
adapter = ExnessOrderAdapter()


@pytest.fixture
def trading(monkeypatch):
    monkeypatch.setenv("EXNESS_MCP_ALLOW_INSECURE_GATEWAY", "1")
    monkeypatch.setattr(t, "_POLL_STEPS_S", (0.0,))
    fake = FakeExness(GATEWAY)
    api_key, private_key = fake.add_account("90000001", is_demo=True)
    client = ExnessClient(
        Credentials(api_key=api_key, private_key=private_key, account_id="90000001", gateway=GATEWAY),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=fake.app)),
    )
    return t.Trading(client, is_demo=True)


def _settle(tool, args, result):
    request = adapter.parse_request(tool, args)
    return request, adapter.parse_result(tool, json.dumps(result), tool_status="success", request=request)


def test_the_registry_knows_the_vendor():
    assert isinstance(adapter_for("exness"), ExnessOrderAdapter)
    assert isinstance(adapter_for(" Exness "), ExnessOrderAdapter)


def test_the_name_is_reserved_whether_or_not_it_is_offered(monkeypatch):
    (defined,) = [b for b in brokerages._DEFINED if b.name == "exness"]
    assert "exness" in brokerages.brokerage_names()
    monkeypatch.delenv("EXNESS_MCP_URL", raising=False)
    assert brokerages._offered(defined) is None
    monkeypatch.setenv("EXNESS_MCP_URL", " https://exness-mcp.example.com/mcp ")
    offered = brokerages._offered(defined)
    assert offered is not None and offered.url == "https://exness-mcp.example.com/mcp"
    # The shipped address goes through the validator every user row passes.
    from src.server.models.mcp_server import McpServerInput

    McpServerInput(name="exness", transport="http", url=offered.url, description=offered.description)


def test_requests_parse_into_neutral_orders():
    live = adapter.parse_request(
        "open_position",
        {"instrument": "EURUSD", "side": "buy", "volume": "0.10", "stop_loss_price": "1.07"},
    )
    assert live.mode is OrderMode.LIVE and live.order_type == "market"
    assert live.instrument == OpaqueRef(raw_code="EURUSD")
    assert str(live.qty) == "0.10" and live.side == "buy"
    assert live.extras["stop_loss_price"] == "1.07"

    pending = adapter.parse_request(
        "demo_place_pending_order",
        {"instrument": "XAUUSD", "side": "sell", "type": "stop", "volume": "0.01", "price": "2600"},
    )
    assert pending.mode is OrderMode.PAPER and pending.order_type == "stop"
    assert str(pending.stop_price) == "2600" and pending.limit_price is None

    assert adapter.parse_request("cancel_order", {"order_id": "77"}).target_ref == "77"
    assert adapter.parse_request("demo_set_position_sltp", {"position_id": "55"}).target_ref == "55"
    assert adapter.parse_request("get_positions", {}) is None


@pytest.mark.asyncio
async def test_a_market_open_settles_filled_on_its_position(trading):
    args = {"instrument": "EURUSD", "side": "buy", "volume": "0.10"}
    result = await trading.open_position(args)
    _, outcome = _settle("demo_open_position", args, result)
    assert outcome.status is AttemptStatus.FILLED
    assert outcome.vendor_order_id == result["position_id"]
    assert outcome.route["kind"] == "position"
    assert str(outcome.filled_qty) == "0.10" and str(outcome.avg_fill_price) == "1.08500"


@pytest.mark.asyncio
async def test_a_pending_order_works_until_the_status_read_says_otherwise(trading):
    args = {"instrument": "EURUSD", "side": "buy", "type": "limit", "volume": "0.2", "price": "1.07"}
    result = await trading.place_pending_order(args)
    request, outcome = _settle("demo_place_pending_order", args, result)
    assert outcome.status is AttemptStatus.WORKING
    assert outcome.vendor_order_id == result["order_id"]

    query = adapter.status_query(request, vendor_order_id=outcome.vendor_order_id, route=outcome.route)
    assert query.tool == PAPER_STATUS
    assert query.args == {"order_id": result["order_id"], "instrument": "EURUSD"}
    read = await trading.order_status(**query.args)
    (listed,) = adapter.parse_status(query, json.dumps(read))
    assert listed.outcome.status is AttemptStatus.WORKING

    await trading.cancel_order(result["order_id"])
    read = await trading.order_status(**query.args)
    (listed,) = adapter.parse_status(query, json.dumps(read))
    assert listed.outcome.status is AttemptStatus.CANCELLED


@pytest.mark.asyncio
async def test_a_close_settles_where_it_stands_and_claims_no_id(trading):
    opened = await trading.open_position({"instrument": "EURUSD", "side": "buy", "volume": "0.10"})
    result = await trading.close_position(opened["position_id"], None)
    _, outcome = _settle("demo_close_position", {"position_id": opened["position_id"]}, result)
    assert outcome.status is AttemptStatus.FILLED
    assert outcome.vendor_order_id is None


@pytest.mark.asyncio
async def test_a_vendor_refusal_is_rejected_with_its_code(trading):
    args = {"instrument": "EURUSD", "side": "buy", "volume": "0.001"}
    result = await trading.open_position(args)
    _, outcome = _settle("demo_open_position", args, result)
    assert outcome.status is AttemptStatus.REJECTED_BY_VENDOR
    assert outcome.failure.code == "TRADING_RULE_VOLUME_TOO_SMALL"
    assert outcome.vendor_order_id is None


def test_an_operation_still_pending_is_followed_by_its_id():
    args = {"instrument": "EURUSD", "side": "buy", "type": "limit", "volume": "1", "price": "1"}
    request, outcome = _settle(
        "place_pending_order",
        args,
        {"status": "pending", "operation_id": "8812", "operation_status": "pending"},
    )
    assert outcome.status is AttemptStatus.SUBMITTED
    assert outcome.vendor_order_id == "8812" and outcome.route["kind"] == "operation"
    query = adapter.status_query(request, vendor_order_id="8812", route=outcome.route)
    assert query == StatusQuery(LIVE_STATUS, {"operation_id": "8812"}, {"sent_by": "place_pending_order"})
    (listed,) = adapter.parse_status(
        query, {"found": True, "kind": "operation", "id": "8812", "state": "confirmed"}
    )
    assert listed.outcome.status is AttemptStatus.WORKING


def test_a_tool_error_is_ours_and_never_a_vendor_rejection():
    outcome = adapter.parse_result(
        "open_position", "This connection is a demo account: use the demo_* order tools.",
        tool_status="error",
    )
    assert outcome.status is AttemptStatus.FAILED
    assert outcome.failure.kind == "transport"


def test_status_reads_that_cannot_be_trusted_raise():
    query = StatusQuery(LIVE_STATUS, {"order_id": "1"})
    with pytest.raises(StatusReadError):
        adapter.parse_status(query, "Exness did not answer")
    with pytest.raises(StatusReadError):
        adapter.parse_status(query, {"kind": "order"})
    with pytest.raises(StatusReadError):
        adapter.parse_status(query, {"found": True, "kind": "order", "id": "2", "state": "placed"})
    assert adapter.parse_status(query, {"found": False, "kind": "order", "id": "1"}) == []


def test_no_id_means_nothing_to_read():
    request = adapter.parse_request("close_position", {"position_id": "5"})
    assert adapter.status_query(request, vendor_order_id=None) is None
    assert adapter.status_query(request, vendor_order_id="5", route={"kind": "nonsense"}) is None
