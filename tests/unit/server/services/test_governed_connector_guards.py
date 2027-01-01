"""What a connector family's governed calls must hold to before anyone is asked.

A family claims a host because its tools are not ordinary ones: an order call
whose arguments could mean one thing on the approval card and another at the
vendor is refused before the card. A tool no group names stays in the sandbox,
and discovery logs it.
"""

from __future__ import annotations

from types import MappingProxyType
from typing import Any

import pytest

from src.server.services import connector_families
from src.server.services.brokerage_orders import adapter_for, argument_problem
from src.server.services.connector_families import Curated, Curation
from src.server.services.egress import direct_tools
from src.server.services.egress import order_ledger as ledger_module
from src.server.services.egress.jsonrpc import colliding_keys, fold_key
from src.server.services.egress.order_ledger import OrderAttemptLedger
from src.server.services.mcp_tool_split import DirectServerTools, DirectTool
from src.server.services.tool_binding import OrderPolicy, Resolved
from tests.unit.server.services.test_order_ledger import standing  # noqa: F401 (autouse)

finance = pytest.mark.pack("finance")

VENDORS = ("robinhood", "ibkr", "webull", "moomoo")


# -- the fold every governed argument is compared under ----------------------


@pytest.mark.parametrize(
    "spellings",
    [
        ("limit_price", "LIMIT_PRICE"),
        ("limit_price", "LimitPrice"),
        ("limit_price", "limit-price"),
        ("quantity", "Ｑuantity"),
    ],
)
def test_spellings_a_lenient_parser_reads_as_one_fold_to_one(spellings):
    assert len({fold_key(s) for s in spellings}) == 1


def test_colliding_keys_are_found_at_any_depth():
    assert colliding_keys({"qty": 1, "price": 2}) is None
    assert colliding_keys({"qty": 1, "Qty": 2}) == ("Qty", "qty")
    assert colliding_keys({"legs": [{"side": "buy", "Side": "sell"}]}) == ("Side", "side")
    assert colliding_keys({"a": {"b": {"x_y": 1, "xY": 2}}}) == ("xY", "x_y")


# -- an order call's arguments, for every adapter -----------------------------


def _problem(vendor: str, args: dict, *, parameters: list[str] | None) -> str | None:
    """The check as the ledger runs it: with the vendor adapter's aliases."""
    aliases = adapter_for(vendor).request_aliases
    return argument_problem(args, parameters=parameters, aliases=aliases)


@pytest.mark.parametrize("vendor", VENDORS)
def test_every_adapter_refuses_two_spellings_of_one_key(vendor):
    args = {"quantity": "1", "Quantity": "100"}
    problem = _problem(vendor, args, parameters=["quantity", "Quantity"])
    assert problem and "same field" in problem


@pytest.mark.parametrize("vendor", VENDORS)
def test_every_adapter_refuses_a_key_the_schema_does_not_declare(vendor):
    problem = _problem(
        vendor, {"symbol": "AAPL", "limitPrice": "1"}, parameters=["symbol", "limit_price"]
    )
    assert problem == "'limitPrice' is not a parameter of this tool"


@pytest.mark.parametrize("vendor", VENDORS)
def test_unknown_parameters_refuse_rather_than_pass(vendor):
    problem = _problem(vendor, {"symbol": "AAPL"}, parameters=None)
    assert problem and "not known" in problem


@pytest.mark.parametrize("vendor", VENDORS)
@pytest.mark.parametrize("number", [float("nan"), float("inf"), float("-inf")])
def test_a_number_json_cannot_carry_is_refused(vendor, number):
    problem = _problem(vendor, {"legs": [{"qty": number}]}, parameters=["legs"])
    assert problem == "a number in the order is not finite"


@pytest.mark.parametrize("vendor", VENDORS)
def test_a_clean_call_passes(vendor):
    args = {"symbol": "AAPL", "quantity": "3", "legs": [{"side": "buy"}]}
    assert _problem(vendor, args, parameters=sorted(args)) is None


@pytest.mark.parametrize(
    "args",
    [
        {"account_number": "1", "price": "180", "limit_price": "1"},
        {"account_number": "1", "quantity": "1", "asset_quantity": "100"},
        {"account_number": "1", "rhs_account_number": "2"},
        {"symbol": "AAPL", "instrument_id": "another-instrument"},
        {"market_hours": "regular_hours", "extended_hours": True},
        {"legs": [{"option_id": "a", "id": "b"}]},
        {"legs": [{"strike_price": "150", "strike": "1"}]},
        {"legs": [{"option_id": "a"}], "option_id": "b"},
    ],
    ids=[
        "price",
        "quantity",
        "account",
        "instrument",
        "session",
        "leg-id",
        "leg-strike",
        "legs-and-top-leg",
    ],
)
def test_robinhood_refuses_two_aliases_of_one_field(args):
    """Aliases the adapter reads as one field are refused."""
    problem = _problem("robinhood", args, parameters=sorted(args))
    assert problem and "same field" in problem


def test_robinhood_reads_the_price_the_card_shows_once_only_one_is_sent():
    args = {
        "account_number": "1",
        "symbol": "AAPL",
        "side": "buy",
        "type": "limit",
        "quantity": "3",
        "limit_price": "180.25",
    }
    assert _problem("robinhood", args, parameters=sorted(args)) is None


def test_the_check_without_an_adapter_still_refuses_collisions():
    assert argument_problem({"a": 1, "A": 2}, parameters=["a", "A"])
    assert argument_problem({"a": 1}, parameters=["a"]) is None


# -- the ledger refuses before the card --------------------------------------


def _stamp(**overrides: Any) -> dict[str, Any]:
    stamp = {
        "server": "robinhood",
        "tool": "place_equity_order",
        "vendor": "robinhood",
        "approval": True,
        "order": {"action": "place", "mode": "live"},
        "parameters": ["account_number", "symbol", "quantity", "price", "limit_price"],
    }
    stamp.update(overrides)
    return stamp


class _Rows:
    def __init__(self) -> None:
        self.row: dict[str, Any] = {}
        self.refused: list[tuple[str, str]] = []

    async def insert_attempt(self, **kwargs: Any) -> dict[str, Any]:
        self.row = {
            "attempt_id": "55555555-5555-4555-8555-555555555555",
            "approval_required": kwargs["approval_required"],
            "vendor": kwargs["vendor"],
            "tool": kwargs["tool"],
            "action": kwargs["action"],
            "mode": kwargs["mode"],
            "account_ref": kwargs["account_ref"],
            "order_json": kwargs["order"],
            "status": str(kwargs["status"]),
        }
        return dict(self.row)

    async def refuse_attempt(
        self, attempt_id: str, reason: str, *, code: str | None = None, conn: Any = None
    ) -> dict[str, Any] | None:
        self.refused.append((attempt_id, reason))
        self.row.update(status="refused", failure={"kind": "policy", "code": code, "message": reason})
        return dict(self.row)

    async def consume_attempt(self, attempt_id: str) -> dict[str, Any] | None:
        return None

    async def get_attempt(self, attempt_id: str) -> dict[str, Any] | None:
        return dict(self.row)

    async def no_parent(self, *_a: Any, **_k: Any) -> None:
        return None


@pytest.fixture
def rows(monkeypatch) -> _Rows:
    db = _Rows()
    for name in ("insert_attempt", "refuse_attempt", "consume_attempt", "get_attempt"):
        monkeypatch.setattr(ledger_module, name, getattr(db, name))
    monkeypatch.setattr(ledger_module, "latest_attempt_for_vendor_order", db.no_parent)
    return db


@pytest.mark.asyncio
async def test_an_order_whose_card_could_differ_is_refused_and_never_asked(
    rows, monkeypatch, caplog
):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    ledger = OrderAttemptLedger(user_id="u1", thread_id="t1")
    args = {"account_number": "1", "symbol": "AAPL", "quantity": "1", "price": "180",
            "limit_price": "1"}

    with caplog.at_level("WARNING", logger=ledger_module.__name__):
        proposed = await ledger.propose("msg-1", "call-1", "rh_place", _stamp(), args)

    [line] = [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith("[guard:orders.arguments]")
    ]
    assert "brokerage robinhood tool 'place_equity_order'" in line
    # Key names only, never the order's values.
    assert "AAPL" not in line and "180" not in line

    assert proposed.awaiting_decision is False
    [(attempt_id, reason)] = rows.refused
    assert attempt_id == proposed.attempt_id
    assert reason.startswith("Refused:") and "'price' and 'limit_price'" in reason

    # The governance layer says "Refused:" itself, so the reason it is handed
    # carries no second one.
    refusal = await ledger.consume(proposed.attempt_id)
    assert refusal.reason == reason.removeprefix("Refused:").strip()
    assert not refusal.reason.startswith("Refused")


@pytest.mark.asyncio
async def test_a_key_the_binder_did_not_declare_is_refused(rows):
    ledger = OrderAttemptLedger(user_id="u1", thread_id="t1")
    args = {"account_number": "1", "symbol": "AAPL", "quantity": "1", "Quantity": "9"}

    proposed = await ledger.propose("msg-1", "call-1", "rh_place", _stamp(), args)

    assert proposed.awaiting_decision is False
    assert "'Quantity' is not a parameter" in rows.refused[0][1]
    assert rows.row["failure"]["code"] == "unclear_order"


@pytest.mark.asyncio
async def test_a_stamp_naming_no_parameters_refuses(rows):
    ledger = OrderAttemptLedger(user_id="u1", thread_id="t1")
    stamp = _stamp()
    del stamp["parameters"]

    proposed = await ledger.propose(
        "msg-1", "call-1", "rh_place", stamp, {"account_number": "1", "symbol": "AAPL"}
    )

    assert proposed.awaiting_decision is False
    assert rows.refused


@pytest.mark.asyncio
async def test_a_clean_order_is_put_to_the_user(rows):
    ledger = OrderAttemptLedger(user_id="u1", thread_id="t1")
    args = {"account_number": "1", "symbol": "AAPL", "quantity": "1", "limit_price": "180"}

    proposed = await ledger.propose("msg-1", "call-1", "rh_place", _stamp(), args)

    assert proposed.awaiting_decision is True
    assert rows.refused == []


# -- the binder names an order tool's parameters -----------------------------


def _direct(name: str, *, order: bool) -> DirectTool:
    schema = {
        "name": name,
        "description": "d",
        "input_schema": {
            "type": "object",
            "properties": {"symbol": {"type": "string"}, "quantity": {"type": "string"}},
        },
    }
    policy = OrderPolicy("place", "live", True, preapproval=True) if order else None
    return DirectTool(schema, Resolved("direct", "policy", order=policy))


@pytest.mark.asyncio
async def test_an_order_tools_stamp_names_its_declared_parameters(monkeypatch):
    monkeypatch.setattr(direct_tools, "EGRESS_RELAY_SECRET", "s" * 32)
    binding = await direct_tools.prepare_direct_mcp_tools(
        user_id="u",
        workspace_id="w",
        sandbox_id="sb",
        grants={"rh": "grant-1"},
        by_server={
            "rh": DirectServerTools(
                tools=(_direct("place_equity_order", order=True), _direct("quote", order=False)),
                vendor="robinhood",
            )
        },
    )

    stamps = {t.metadata["direct_mcp"]["tool"]: t.metadata["direct_mcp"] for t in binding.tools}
    assert stamps["place_equity_order"]["parameters"] == ["quantity", "symbol"]
    assert "parameters" not in stamps["quote"]
    # What a trading plan is asked by, until a turn has to ask about each order.
    assert stamps["place_equity_order"]["preapproval"] is True
    binding.ask_every_order()
    assert stamps["place_equity_order"]["approval"] is True
    assert stamps["place_equity_order"]["preapproval"] is False
    assert "preapproval" not in stamps["quote"]


@pytest.mark.asyncio
async def test_an_order_tools_stamp_follows_a_root_ref_to_its_parameters(monkeypatch):
    monkeypatch.setattr(direct_tools, "EGRESS_RELAY_SECRET", "s" * 32)
    tool = _direct("place_equity_order", order=True)
    tool.schema["input_schema"] = {
        "$ref": "#/$defs/order",
        "$defs": {
            "order": {
                "type": "object",
                "properties": {"symbol": {"type": "string"}, "quantity": {"type": "string"}},
            }
        },
    }
    binding = await direct_tools.prepare_direct_mcp_tools(
        user_id="u",
        workspace_id="w",
        sandbox_id="sb",
        grants={"rh": "grant-1"},
        by_server={"rh": DirectServerTools(tools=(tool,), vendor="robinhood")},
    )

    [bound] = binding.tools
    parameters = bound.metadata["direct_mcp"]["parameters"]
    assert parameters == ["quantity", "symbol"]
    assert argument_problem({"symbol": "AAPL", "quantity": "1"}, parameters=parameters) is None
    assert argument_problem({"symbol": "AAPL", "side": "buy"}, parameters=parameters) is not None


# -- a tool no group names stays in the sandbox, and is logged ----------------


@finance
def test_never_classified_leaves_out_a_tool_read_and_withheld():
    assert connector_families.curated("moomoo").never_classified("a_tool_shipped_later")
    assert not connector_families.curated("ibkr").never_classified("provide_customer_feedback")
    assert not connector_families.curated("moomoo").never_classified("quote_market_snapshot")


def test_a_server_no_family_curates_is_not_judged():
    assert not connector_families.curated(None).never_classified("anything")


def test_a_member_known_and_not_curated_yet_has_nothing_to_classify():
    policy = Curated(MappingProxyType({}), Curation())
    assert not policy.never_classified("anything")




@finance
def test_a_tool_no_group_classifies_keeps_its_wrapper():
    from src.server.services.mcp_tool_split import split_server_tools

    tools = [{"name": "quote_market_snapshot"}, {"name": "trade_shipped_later"}]
    sandbox, direct = split_server_tools(tools, denied=frozenset(), plan=None, vendor="moomoo")
    assert [t["name"] for t in sandbox] == ["quote_market_snapshot", "trade_shipped_later"]
    assert direct is None


@finance
def test_discovery_warns_once_per_member_and_tool(monkeypatch, caplog):
    monkeypatch.setattr(connector_families, "_NOTED", set())
    tools = [
        {"name": "trade_shipped_later", "input_schema": {"secret": "x"}},
        {"name": "quote_market_snapshot"},
    ]
    with caplog.at_level("WARNING", logger="src.server.services.connector_families"):
        connector_families.note_unclassified("https://mcp.moomoo.com/mcp", tools)
        connector_families.note_unclassified("https://mcp.moomoo.com/mcp", tools)
        connector_families.note_unclassified("https://mcp.example.com/mcp", tools)
    lines = [r.getMessage() for r in caplog.records]
    assert len(lines) == 1
    assert "moomoo" in lines[0] and "trade_shipped_later" in lines[0]
    assert "secret" not in lines[0]
