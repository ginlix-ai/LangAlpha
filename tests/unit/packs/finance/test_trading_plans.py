"""Which orders a trading plan covers, judged from the order as read."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import dataclasses
from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from src.packs.finance.trading_plans import (
    MISS_WORDS,
    OrderChain,
    PlacedCall,
    PlanTerms,
    Used,
    changed,
    in_words,
    miss_words,
    used_by,
    _most,
    why_not,
    worst_value,
)
from src.server.services.brokerage_orders import BrokerOrder, adapter_for

pytestmark = pytest.mark.pack("finance")


#: Every limit said, and none of them set.
NO_LIMITS = {
    "symbols": None, "markets": None, "max_buy_price": None, "min_sell_price": None,
    "max_quantity": None, "max_value": None, "brokerage": None, "account": None,
    "expires_at": None,
}


def _terms(**over: Any) -> PlanTerms:
    return PlanTerms(**{**NO_LIMITS, "mode": "live", "sides": ["buy"], "symbols": ["AAPL"], **over})


def _order(**over: Any) -> BrokerOrder:
    """60 AAPL at 396.50, as moomoo's live placement reads."""
    return BrokerOrder.model_validate(
        {
            "vendor": "moomoo",
            "account_ref": "77",
            "mode": "live",
            "action": "place",
            "asset_class": "equity",
            "instrument": {"kind": "equity", "symbol": "AAPL", "venue": "US"},
            "side": "buy",
            "qty": "60",
            "order_type": "limit",
            "limit_price": "396.5",
            "currency": "USD",
            **over,
        }
    )


def _call(order: BrokerOrder, status: str = "approved", **over: Any) -> PlacedCall:
    return PlacedCall(
        **{"attempt_id": "a1", "action": "place", "status": status, "order": order, **over}
    )


def _used(*calls: PlacedCall) -> Used:
    """What separate orders take, each change listed after the order it names."""
    chains: list[list[PlacedCall]] = []
    for call in calls:
        chains.append([call]) if call.parent_id is None else chains[-1].append(call)
    return used_by(OrderChain(tuple(chain)) for chain in chains)


def _miss(
    terms: PlanTerms, order: BrokerOrder, *before: PlacedCall, brokerage="moomoo", closes=True
):
    miss = why_not(
        terms, order, brokerage=brokerage, closes=closes,
        after=_used(*before, _call(order, attempt_id="new")),
    )
    return miss.code if miss else None


APPLE = {"max_buy_price": 400, "max_quantity": 100}


# -- the user's own examples ---------------------------------------------------


@pytest.mark.parametrize(
    ("terms", "order", "miss"),
    [
        # "apple below 400 cap at 100 shares"
        (APPLE, {}, None),
        (APPLE, {"limit_price": "400"}, None),
        (APPLE, {"limit_price": "400.01"}, "buy_price"),
        (APPLE, {"qty": "101"}, "quantity"),
        (APPLE, {"side": "sell"}, "side"),
        (APPLE, {"order_type": "market", "limit_price": None}, "no_limit_price"),
        # moomoo takes a price on a market order and ignores it.
        (APPLE, {"order_type": "market", "limit_price": "300"}, "no_limit_price"),
        # "apple at any price any amount"
        ({}, {"qty": "100000", "order_type": "market", "limit_price": None}, None),
        ({}, {"instrument": {"kind": "equity", "symbol": "TSLA", "venue": "US"}}, "symbol"),
        # "apple through a specific broker only"
        ({"brokerage": "robinhood"}, {}, "brokerage"),
        ({"brokerage": "moomoo", "account": "77"}, {}, None),
        ({"brokerage": "moomoo", "account": "78"}, {}, "account"),
        # "any us stock"
        ({"symbols": None, "markets": ["us"]}, {}, None),
        (
            {"symbols": None, "markets": ["us"]},
            {"instrument": {"kind": "equity", "symbol": "00700", "venue": "HK"}, "currency": None},
            "symbol",
        ),
    ],
)
def test_the_plan_the_user_described_covers_what_it_says(terms, order, miss):
    assert _miss(_terms(**terms), _order(**order)) == miss


def test_a_plan_is_for_one_kind_of_money():
    paper, live = _order(mode="paper"), _order()
    assert _miss(_terms(), paper) == "paper"
    assert _miss(_terms(mode="paper"), live) == "live"
    assert _miss(_terms(mode="paper"), paper) is None
    # An instruction staged at the brokerage is one click from real money.
    assert _miss(_terms(), _order(mode="staged", action="stage")) is None


def test_an_expired_plan_covers_nothing():
    past = datetime.now(UTC) - timedelta(minutes=1)
    assert _miss(_terms(expires_at=past), _order()) == "expired"


def test_a_short_sale_is_covered_only_where_the_plan_says_so():
    sells, shorts = _terms(sides=["sell"]), _terms(sides=["sell"], allow_short=True)
    assert _miss(sells, _order(side="sell_short")) == "short"
    assert _miss(shorts, _order(side="sell_short")) is None
    assert _miss(_terms(), _order(side="sell_short")) == "side"
    # Buying one back takes a short off, which a plan that buys covers.
    assert _miss(_terms(), _order(side="buy_to_cover")) is None


def test_a_sell_that_could_be_a_short_sale_asks_like_one():
    sell = _order(side="sell")
    assert _miss(_terms(sides=["sell"]), sell, closes=True) is None
    assert _miss(_terms(sides=["sell"]), sell, closes=False) == "may_short"
    assert _miss(_terms(sides=["sell"], allow_short=True), sell, closes=False) is None
    # What else stops it is said first, and needs no look at the account.
    assert _miss(_terms(sides=["sell"], max_quantity=5), sell, closes=False) == "quantity"


@pytest.mark.parametrize("side", ["sell", "sell_short"])
def test_a_money_limit_holds_no_sell_sized_in_shares(side):
    """Its limit is the least it can bring: 100 shares at 1 sell for 200 each."""
    order = _order(side=side, qty="100", limit_price="1")
    assert worst_value(order) is None
    assert _miss(_terms(sides=["sell"], allow_short=True, max_value=100), order) == "sell_value"
    assert _miss(_terms(sides=["sell"], allow_short=True, max_quantity=100), order) is None
    by_amount = _order(side=side, qty=None, notional={"amount": "100", "currency": "USD"})
    assert _miss(_terms(sides=["sell"], allow_short=True, max_value=100), by_amount) is None


@pytest.mark.parametrize(
    ("vendor", "tool", "args", "only_held"),
    [
        ("moomoo", "trading_order_place", {"code": "US.AAPL", "side": "SELL"}, False),
        ("moomoo", "sim_trade_input_order", {"symbol": "AAPL", "market": 100, "order_side": 2}, False),
        ("moomoo", "crypto_account_create_order", {"symbol": "BTCUSD", "side": "SELL"}, True),
        ("ibkr", "submit_order", {"contract_id_ex": "1", "side": "SELL"}, False),
        ("robinhood", "place_equity_order", {"symbol": "AAPL", "side": "sell"}, True),
        ("robinhood", "place_option_order", {"legs": [{"option_id": "o", "side": "sell", "position_effect": "close"}]}, True),
        ("robinhood", "place_option_order", {"legs": [{"option_id": "o", "side": "sell", "position_effect": "open"}]}, False),
        ("robinhood", "place_option_order", {"legs": [{"option_id": "o", "side": "sell"}]}, False),
    ],
)
def test_which_sells_a_brokerage_never_fills_past_what_is_held(vendor, tool, args, only_held):
    adapter = adapter_for(vendor)
    assert adapter.sells_only_what_is_held(adapter.parse_request(tool, args)) is only_held


def test_the_floor_holds_sells_and_not_buys():
    terms = _terms(sides=["buy", "sell"], min_sell_price=300)
    assert _miss(terms, _order(side="sell", limit_price="299")) == "sell_price"
    assert _miss(terms, _order(side="buy", limit_price="299")) is None


# -- what an order does not say is never assumed -------------------------------


def test_an_option_on_a_named_stock_is_not_the_stock():
    option = {
        "asset_class": "option",
        "instrument": {
            "kind": "option", "underlying": "AAPL", "expiration": "2027-01-15",
            "strike": "400", "right": "C", "multiplier": 100,
        },
        "qty": "1", "limit_price": "3.4",
    }
    assert _miss(_terms(), _order(**option)) == "asset_class"
    assert _miss(_terms(asset_classes=["option"]), _order(**option)) is None
    # A premium is quoted per share and sold per contract.
    assert worst_value(_order(**option)) == Decimal("340")
    assert _miss(_terms(asset_classes=["option"], max_value=339), _order(**option)) == "value"


def test_a_brokerage_that_names_a_contract_number_matches_only_a_plan_for_anything():
    ibkr = adapter_for("ibkr").parse_request(
        "submit_order",
        {"contract_id_ex": "265598", "side": "BUY", "size": 10, "order_type": "LIMIT", "limit_price": 390},
    )
    assert _miss(_terms(), ibkr, brokerage="ibkr") == "unnamed"
    anything = {"symbols": None, "asset_classes": None}
    assert _miss(_terms(**anything), ibkr, brokerage="ibkr") is None
    # Its currency is nowhere in the call, so no money limit can hold it.
    money = {**anything, "max_value": 10000, "currency": "USD"}
    assert _miss(_terms(**money), ibkr, brokerage="ibkr") == "currency"


def test_a_spread_is_never_covered():
    spread = {"asset_class": "option_combo", "instrument": {"kind": "combo", "legs": [{"a": 1}]}}
    assert _miss(_terms(symbols=None, asset_classes=None), _order(**spread)) == "several_legs"


def test_an_order_with_no_side_or_size_is_never_covered():
    anything = _terms(symbols=None, asset_classes=None)
    assert _miss(anything, _order(side=None)) == "unread"
    assert _miss(anything, _order(qty=None)) == "unread"


def test_an_order_sent_by_amount_is_held_by_money_and_not_by_shares():
    by_amount = _order(
        qty=None, notional={"amount": "500", "currency": "USD"}, limit_price="390",
    )
    assert _miss(_terms(max_value=500), by_amount) is None
    assert _miss(_terms(max_value=499), by_amount) == "value"
    assert _miss(_terms(max_quantity=5), by_amount) == "no_quantity"
    at_market = by_amount.model_copy(update={"order_type": "market", "limit_price": None})
    assert _miss(_terms(max_value=500), at_market) == "no_limit_price"


def test_a_total_that_cannot_be_worked_out_asks_and_says_which():
    future = _order(asset_class="future", instrument={"kind": "future", "symbol": "ESH27"})
    terms = _terms(symbols=None, asset_classes=["future"], max_value=10**9, currency="USD")
    assert _miss(terms, future) == "no_value"
    # An order the user approved by amount has no share count to take away.
    by_amount = _order(qty=None, notional={"amount": "500", "currency": "USD"})
    assert _miss(_terms(max_quantity=100), _order(), _call(by_amount, "working")) == "uncounted"
    at_market = _order(order_type="market", limit_price=None)
    assert _miss(_terms(max_value=10**9), _order(), _call(at_market, "working")) == "uncounted"


@pytest.mark.parametrize("code", ["00700", "0700", "700"])
def test_a_hong_kong_code_matches_however_it_is_padded(code):
    order = _order(
        instrument={"kind": "equity", "symbol": code, "venue": "HK"},
        currency=None, limit_price="390",
    )
    terms = _terms(symbols=["700.HK"], max_buy_price=400)
    # moomoo names no currency in Hong Kong, whose counters trade in several;
    # the code says which.
    assert terms.currency == "HKD"
    assert _miss(terms, order) is None


def test_each_spelling_of_a_us_class_share_matches():
    robinhood = _order(vendor="robinhood", instrument={"kind": "equity", "symbol": "BRK.B"})
    assert _miss(_terms(symbols=["BRK-B"]), robinhood) is None


# -- what the plan has left ----------------------------------------------------


def test_orders_add_up_and_what_did_not_fill_comes_back():
    first = _order(qty="60")
    terms = _terms(**APPLE)
    forty, fifty = _order(qty="40"), _order(qty="50")
    assert _miss(terms, forty, _call(first, "working")) is None
    assert _miss(terms, fifty, _call(first, "working")) == "quantity"
    cancelled = _call(first, "cancelled", filled_qty=Decimal(20), fill_final=True)
    assert _miss(terms, _order(qty="80"), cancelled) is None
    assert _miss(terms, _order(qty="81"), cancelled) == "quantity"
    for never_sent in ("refused", "rejected_by_vendor", "failed"):
        assert _miss(terms, _order(qty="100"), _call(first, never_sent)) is None


def test_an_order_nobody_can_place_counts_whole():
    for status in ("unknown", "submitting", "handed_off", "pending_confirm"):
        assert _used(_call(_order(), status)).quantity == 60


def test_a_fill_counts_at_what_it_filled_at():
    filled = _call(_order(), "filled", filled_qty=Decimal(60), avg_price=Decimal(390), fill_final=True)
    assert _used(filled) == Used(Decimal(60), Decimal(23400))


def test_a_change_counts_with_the_order_it_changes():
    root = _call(_order(qty="60"), "working", vendor_order_id="v1")
    more = _call(
        BrokerOrder(vendor="moomoo", target_ref="v1", qty="80"),
        "submitted", attempt_id="a2", action="replace", parent_id="a1", vendor_order_id="v1",
    )
    assert _used(root, more).quantity == 80
    # Turned down, it changed nothing.
    refused = _call(more.order, "rejected_by_vendor", attempt_id="a2", action="replace", parent_id="a1")
    assert _used(root, refused).quantity == 60


def test_a_change_answered_with_another_order_is_not_counted_on():
    """Whether the new order's 100 includes the 50 filled is the brokerage's to
    say, so nothing more goes out unasked on a guess."""
    root = _call(_order(qty="100"), "cancelled", vendor_order_id="v1", filled_qty=Decimal(50), fill_final=True)
    renamed = _changes(root, {"qty": "100"}, ids=("v1", "v2"))[0]
    assert _used(root, renamed) == Used(None, None)
    assert _miss(_terms(max_quantity=10**6), _order(), root, renamed) == "uncounted"


def _changes(root: PlacedCall, *said: dict[str, Any], status="submitted", ids=("v1", "v1", "v1")):
    return [
        _call(
            BrokerOrder(vendor="moomoo", target_ref=was, **over), status,
            attempt_id=f"c{at}", action="replace", parent_id=root.attempt_id, vendor_order_id=now,
        )
        for at, (over, was, now) in enumerate(zip(said, ids, ids[1:], strict=False))
    ]


def test_changes_add_to_the_ones_before_them():
    """Each names only what it changes, so read alone the second is 60 shares."""
    root = _call(_order(qty="60", limit_price="100"), "working", vendor_order_id="v1")
    size, price = _changes(root, {"qty": "80"}, {"limit_price": "300"})
    assert _used(root, size, price) == Used(Decimal(80), Decimal(24000))


def test_a_change_turned_down_does_not_end_the_order():
    root = _call(_order(qty="60"), "working", vendor_order_id="v1")
    refused = _changes(root, {"qty": "80"}, status="rejected_by_vendor")[0]
    answered = dataclasses.replace(refused, filled_qty=Decimal(10))
    assert _used(root, answered).quantity == 60


def test_the_same_money_at_a_new_price_is_not_more_of_it():
    root = _call(_order(qty="100", limit_price="10"), "working", vendor_order_id="v1")
    fewer = _changes(root, {"qty": "50", "limit_price": "20"})[0]
    assert _used(root, fewer) == Used(Decimal(100), Decimal(1000))
    # Nor once half of it filled and nobody said at what.
    filled = dataclasses.replace(fewer, filled_qty=Decimal(50))
    assert _used(root, filled) == Used(Decimal(100), Decimal(1000))


@pytest.mark.parametrize(
    ("vendor", "tool", "args"),
    [
        ("robinhood", "place_equity_order", {
            "account_number": "77", "symbol": "AAPL", "side": "buy", "type": "limit",
            "limit_price": "200", "quantity": "1", "dollar_amount": "1000000",
        }),
        ("webull", "place_stock_instruction", {"account_id": "77", "new_orders": [{
            "symbol": "AAPL", "market": "US", "side": "BUY", "order_type": "LIMIT",
            "limit_price": "200", "entrust_type": "AMOUNT", "quantity": "1",
            "total_cash_amount": "1000000",
        }]}),
        ("moomoo", "crypto_account_create_order", {
            "acc_id": "77", "symbol": "BTCUSD", "side": "BUY", "ord_type": "LIMIT",
            "price": "200", "qty": "1", "cash_order_qty": "1000000",
        }),
        ("ibkr", "submit_order", {
            "contract_id_ex": "265598", "side": "BUY", "order_type": "LIMIT",
            "limit_price": 200, "size": 1, "cash_size": 1000000, "tif": "DAY",
        }),
    ],
)
def test_an_order_sized_both_ways_asks(vendor, tool, args):
    """Which of the two the brokerage goes by is its own to say."""
    order = adapter_for(vendor).parse_request(tool, args)
    assert order.qty == 1 and order.notional.amount == 1000000
    anything = _terms(symbols=None, asset_classes=None, max_quantity=5)
    assert _miss(anything, order, brokerage=vendor) == "unread"
    # One the user approved by hand leaves nothing to count the rest by.
    held = _call(_order(notional={"amount": "10", "currency": "USD"}), "working")
    assert _miss(_terms(max_quantity=10**6), _order(), held) == "uncounted"


def test_an_order_type_nobody_can_read_asks():
    assert _miss(_terms(max_quantity=100), _order(order_type=None)) == "unread"


def test_a_fill_with_no_price_counts_at_the_dearest_it_can_have_met():
    root = _call(
        _order(qty="100", limit_price="10"), "partially_filled", vendor_order_id="v1",
        filled_qty=Decimal(50),
    )
    cheaper = _changes(root, {"limit_price": "5"})[0]
    assert _used(root, cheaper).value == 1000


@pytest.mark.parametrize(
    ("filled", "versions", "most"),
    [
        ((0, 0), [(100, 10), (50, 20)], 1000),
        ((0, 0), [(50, 10), (100, 5)], 750),
        ((0, 0), [(50, 5), (100, 10)], 1000),
        ((50, 50), [(10, 100), (100, 10)], 550),
        ((50, 500), [(100, 10), (100, 5)], 1000),
    ],
)
def test_the_most_an_order_can_come_to(filled, versions, most):
    said = [(Decimal(q), Decimal(p)) for q, p in versions]
    assert _most(Decimal(filled[0]), Decimal(filled[1]), said) == most
    # Against every way of filling it unit by unit.
    ways = {filled[0]: filled[1]}
    for size, price in versions:
        for at in range(size):
            if at in ways:
                ways[at + 1] = max(ways.get(at + 1, 0), ways[at] + price)
    assert max(ways.values()) == most


def test_a_change_nobody_answered_for_leaves_both_ways_the_order_could_stand():
    root = _call(_order(qty="60", limit_price="100"), "working", vendor_order_id="v1")
    smaller = _changes(root, {"qty": "10"}, status="unknown")[0]
    dearer = _changes(root, {"limit_price": "200"})[0]
    assert _used(root, smaller, dearer).value == 12000


def test_a_change_after_part_filled_counts_the_fill_and_the_dearest_the_rest_could_be():
    """50 filled at 10, then 200 in all at 5: 50 more may have met 10 first."""
    root = _call(
        _order(qty="100", limit_price="10"), "partially_filled", vendor_order_id="v1",
        filled_qty=Decimal(50), avg_price=Decimal(10),
    )
    change = _changes(root, {"qty": "200", "limit_price": "5"})[0]
    assert _used(root, change) == Used(Decimal(200), Decimal(1500))


def test_an_end_read_on_the_change_ends_the_order():
    root = _call(_order(qty="60"), "working", vendor_order_id="v1")
    change = _changes(root, {"qty": "80"})[0]
    ended = dataclasses.replace(change, status="cancelled", filled_qty=Decimal(70), fill_final=True)
    assert _used(root, ended).quantity == 70
    silent = dataclasses.replace(ended, fill_final=False)
    assert _used(root, silent).quantity == 80


def test_an_order_that_ended_with_no_word_on_its_fills_counts_whole():
    assert _used(_call(_order(), "cancelled")).quantity == 60
    assert _used(_call(_order(), "cancelled", filled_qty=Decimal(0), fill_final=True)).quantity == 0
    # Nothing had filled when it was last read, which is not when it ended.
    assert _used(_call(_order(), "cancelled", filled_qty=Decimal(0))).quantity == 60
    # A person's copy of an instruction trades under an id of its own.
    assert _used(_call(_order(), "cancelled", action="stage")).quantity == 0


def test_a_change_that_restates_the_order_is_read_as_restated():
    sold = changed(_order(), BrokerOrder(vendor="ibkr", side="sell", qty="5"))
    assert (sold.side, sold.qty, sold.limit_price) == ("sell", 5, Decimal("396.5"))
    by_money = changed(_order(), BrokerOrder(vendor="ibkr", notional={"amount": "2000"}))
    assert by_money.qty is None and by_money.notional.amount == 2000


def test_a_change_let_out_on_an_order_the_user_approved_counts_the_whole_order():
    root = _call(_order(qty="60", limit_price="100"), "working", vendor_order_id="v1")
    assert _used(root, *_changes(root, {"limit_price": "200"})) == Used(Decimal(60), Decimal(12000))


def test_the_room_left_is_what_the_refused_order_would_have_had():
    order = _order(qty="50")
    before = _call(_order(qty="60"), "working")
    miss = why_not(
        _terms(**APPLE), order, brokerage="moomoo", closes=False,
        after=_used(before, _call(order, attempt_id="n")),
    )
    assert miss.params == {"limit": "100", "left": "40"}


# -- a plan that makes no sense is refused in words ----------------------------


@pytest.mark.parametrize(
    ("over", "said"),
    [
        ({"symbols": ["^GSPC"]}, "not something an order can trade"),
        # No order could ever fit these, so the plan would only look as if it covered them.
        ({"symbols": ["MSFT"], "asset_classes": ["crypto"]}, "MSFT is not crypto"),
        ({"symbols": ["AAPL", "BTC-USD"]}, "BTC-USD is crypto"),
        ({"symbols": ["BRK.B"], "asset_classes": ["crypto"]}, "BRK-B is not crypto"),
        ({"symbols": ["0700.HK"], "asset_classes": ["crypto"]}, "0700.HK is not crypto"),
        ({"symbols": ["BTC"], "asset_classes": ["crypto"]}, "such as BTC-USD"),
        ({"symbols": ["BTC-USD"], "asset_classes": ["option", "warrant"]}, "BTC-USD is crypto"),
        ({"symbols": None, "markets": ["mars"]}, "unknown market mars"),
        ({"min_sell_price": 1}, "needs a side that sells"),
        ({"sides": ["sell"], "max_buy_price": 1}, "needs a side that buys"),
        ({"max_buy_price": 1, "asset_classes": ["equity", "option"]}, "exactly one asset class"),
        ({"account": "77"}, "needs its brokerage"),
        ({"symbols": None, "max_value": 5}, "name the currency"),
        ({"symbols": ["AAPL", "0700.HK"], "max_value": 5}, "trade in HKD, USD"),
        ({"max_value": 5, "currency": "HKD"}, "trade in USD"),
        ({"max_quantity": 0}, "greater than 0"),
        ({"sides": []}, "at least 1"),
        ({"allow_short": True}, "allow_short needs a side that sells"),
        ({"max_shares": 5}, "Extra inputs"),
    ],
)
def test_a_plan_that_cannot_hold_says_why(over, said):
    with pytest.raises(ValidationError, match=said):
        _terms(**over)


@pytest.mark.parametrize(
    ("symbols", "kinds"),
    [
        (["AAPL", "BTC-USD"], ["equity", "crypto"]),
        (["AAPL", "BTC-USD"], None),
        (["AAPL"], ["option"]),
        # A coin of one letter reads as a share class with no kind to go by.
        (["S-USD", "ETH-BTC", "PEPE-USDT"], ["crypto"]),
        # Futures codes, which read as listings anywhere else.
        (["ES", "BTC"], ["future"]),
    ],
)
def test_symbols_some_kind_can_trade_are_taken(symbols, kinds):
    assert _terms(symbols=symbols, asset_classes=kinds).symbols == symbols


def test_a_plan_survives_storage():
    terms = _terms(**APPLE, expires_at="2027-01-29T16:00:00-05:00", brokerage="moomoo")
    assert PlanTerms.model_validate(terms.to_json()) == terms
    assert terms.to_json()["max_buy_price"] == "400"


def test_the_words_name_every_limit_and_no_other():
    said = in_words(_terms(**APPLE))
    assert said == (
        "live buy AAPL (equity); buys at 400 USD or less; 100 units in total; "
        "until the user stops it"
    )


def test_every_miss_has_words_for_its_figures():
    figures = {k: "1" for k in ("symbol", "side", "asset_class", "asked", "limit", "left", "currency")}
    for code in MISS_WORDS:
        assert "{" not in miss_words({"code": code, "params": figures})


@pytest.mark.parametrize("limit", sorted(NO_LIMITS))
def test_a_limit_left_out_is_refused_rather_than_read_as_any(limit):
    said = {**NO_LIMITS, "mode": "live", "sides": ["buy"]}
    assert getattr(PlanTerms(**said), limit) is None
    del said[limit]
    with pytest.raises(ValidationError, match=limit):
        PlanTerms(**said)


def test_a_named_symbol_says_its_own_market():
    assert _terms(markets=["us"]).markets is None


def test_a_count_of_nothing_beside_a_sum_of_money_asks():
    """Some brokerages take both fields, and which one they go by is theirs to say."""
    order = _order(qty="0", notional={"amount": "1000", "currency": "USD"})

    assert _miss(_terms(max_value=100, currency="USD"), order) == "unread"
    assert _used(_call(order)) == Used(None, None)


def test_a_change_sent_again_and_again_with_no_word_on_it_is_counted_once():
    """Each could have taken or not, but they are two ways to stand, not 2**40."""
    root = _call(_order())
    again = [
        _call(_order(qty="80"), "unknown", attempt_id=f"c{i}", action="replace", parent_id="a1")
        for i in range(40)
    ]

    chain = OrderChain((root, *again))
    assert len(chain._versions()) == 41
    assert chain.stands.qty == 80 and chain.used == _used(root, again[0])


@pytest.mark.parametrize(
    ("sides", "limit", "said"),
    [
        (["buy", "sell"], {"max_buy_price": 400}, "buys at 400 USD or less; sells at any price"),
        (["buy", "sell"], {"min_sell_price": 400}, "buys at any price; sells at 400 USD or more"),
        (["sell"], {"min_sell_price": 400}, "(equity); short sales not allowed; sells at 400 USD or more"),
    ],
)
def test_a_price_limit_on_one_way_says_the_other_has_none(sides, limit, said):
    words = in_words(_terms(sides=sides, asset_classes=["equity"], **limit))
    assert said in words and words.count("any price") == (len(set(sides) & {"buy"}))
