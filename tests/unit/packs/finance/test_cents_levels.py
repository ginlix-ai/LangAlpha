"""Levels and costs on commodities quoted in cents: a new one keeps its unit, an old one reads by its size."""

from decimal import Decimal

import pytest

from market_protocol.symbology import _seed_registry
from market_protocol.cents_levels import _CENTS_FROM, level_in_dollars
from src.packs.finance.database.market_targets import _normalize
from src.packs.finance.database.portfolio import canonical_holding_cost, holding_in_dollars
from src.packs import automation_saved, automation_shown
from src.server.database.wakeups.contract import normalize
from src.server.models.automation import AutomationResponse


def test_every_code_quoted_in_cents_has_a_cut():
    assert set(_CENTS_FROM) == {k for k, row in _seed_registry().items() if row.get("display_unit") == "USX"}


@pytest.mark.parametrize(("symbol", "stored", "dollars"), [
    ("ZCUSX", 440.0, 4.4),
    ("zcusx", 440.0, 4.4),
    ("ZCUSX", 4.4, 4.4),
    ("SBUSX", 14.5, 0.145),
    ("SBUSX", 0.145, 0.145),
    ("KCUSX", Decimal("282.05"), Decimal("2.8205")),
    ("ZCUSX.US", 440.0, 4.4),
    ("ZCUSX.XNYS", 440.0, 4.4),
    ("ZCUSX.L", 440.0, 440.0),
    ("SBUSX", 150.0, 1.5),
    ("GCUSD", 3550.0, 3550.0),
    ("DFUSX", 45.0, 45.0),
])
def test_a_cents_level_reads_in_dollars_and_a_dollar_one_stays(symbol, stored, dollars):
    assert level_in_dollars(symbol, stored) == dollars


def _alert(symbol, *conditions):
    return {"symbol": symbol, "conditions": [{"type": t, "value": v} for t, v in conditions]}


def test_an_old_alert_shows_its_prices_in_dollars_and_not_its_percentages():
    config = _alert("ZCUSX", ("price_below", 440), ("pct_change_below", 50))
    assert automation_shown("price", config) == _alert("ZCUSX", ("price_below", 4.4), ("pct_change_below", 50))
    assert config["conditions"][0]["value"] == 440
    share = _alert("AAPL", ("price_above", 440))
    assert automation_shown("price", share) == share


@pytest.mark.parametrize(("symbol", "level"), [("SBUSX", 1.5), ("ZCUSX", 4.4), ("ZCUSX", 440)])
def test_a_new_alert_reads_back_as_written(symbol, level):
    config = _alert(symbol, ("price_above", level), ("pct_change_above", 5))
    saved = automation_saved("price", config)
    assert automation_shown("price", saved) == config
    # Written back as it was shown, an old alert is a new one.
    assert automation_saved("price", automation_shown("price", saved)) == saved
    share = _alert("AAPL", ("price_above", 440))
    assert automation_saved("price", share) == share


@pytest.mark.parametrize("config", [None, [], {}, {"symbol": "ZCUSX"}, {"symbol": "ZCUSX", "conditions": [1, {"type": "price_above"}]}])
def test_a_malformed_alert_is_shown_as_stored(config):
    assert automation_shown("price", config) == config


def test_a_response_held_in_another_is_not_converted_again():
    from datetime import UTC, datetime
    from uuid import uuid4

    now = datetime(2026, 12, 30, tzinfo=UTC)
    row = dict(automation_id=uuid4(), user_id="u", name="corn", trigger_type="price", instruction="x", timezone="UTC",
               agent_mode="ptc", thread_strategy="new", status="active", max_failures=3, failure_count=0,
               created_at=now, updated_at=now, trigger_config=_alert("ZCUSX", ("price_below", 44_000)))
    shown = AutomationResponse.model_validate(row)
    assert shown.trigger_config["conditions"][0]["value"] == 440
    assert AutomationResponse.model_validate(shown).trigger_config["conditions"][0]["value"] == 440


def test_a_wakeup_and_a_target_measure_a_move_from_dollars():
    wakeup = normalize({"kind": "price", "symbol": "ZCUSX", "price_kind": "pct_down", "price_value": Decimal(50), "armed_price": Decimal(445)})
    assert (wakeup["price_value"], wakeup["armed_price"]) == (50, 4.45)
    assert normalize({"kind": "price", "symbol": "ZCUSX", "price_kind": "below", "price_value": Decimal(440)})["price_value"] == 4.4
    new = normalize({"kind": "price", "symbol": "SBUSX", "price_kind": "above", "price_value": Decimal("1.5"),
                     "armed_price": Decimal("1.4"), "price_unit": "USD"})
    assert (new["price_value"], new["armed_price"]) == (1.5, 1.4)
    assert normalize(normalize({"kind": "price", "symbol": "ZCUSX", "price_kind": "below", "price_value": Decimal(44_000)}))["price_value"] == 440
    target = _normalize({"symbol": "ZCUSX", "kind": "below", "value": Decimal(440), "armed_price": Decimal(445)})
    assert (target["value"], target["armed_price"]) == (4.4, 4.45)


@pytest.mark.parametrize(("cost", "currency"), [("440", "USD"), ("440", "USX"), ("4.40", "USD"), ("4.40", "USX")])
def test_a_corn_holding_reads_in_dollars(cost, currency):
    row = holding_in_dollars({"symbol": "ZCUSX", "average_cost": Decimal(cost), "currency": currency})
    assert (row["average_cost"], row["currency"]) == (Decimal("4.40"), "USD")


def test_a_cost_written_in_cents_is_stored_in_dollars():
    assert canonical_holding_cost("USX", Decimal("440")) == ("USD", Decimal("4.40"))


@pytest.mark.parametrize(("symbol", "stored", "stated", "currency", "cost"), [
    ("SBUSX", "1.50", "1.50", "USD", "1.50"),
    ("SBUSX", "1.50", None, "USD", "0.015"),
    ("ZCUSX", "450", "4.40", "USD", "4.50"),  # an earlier build changed the cost after
    ("SBUSX", "1.25", "1.50", "USD", "1.25"),  # or averaged a lot into it
    ("SBUSX", "152", "1.50", "USD", "1.52"),
    ("ZCUSX", "4.40", "4.40", "USX", "4.40"),
    ("GCUSD", "355000", None, "USX", "3550"),
    ("GCUSD", "3550", "3550", "USX", "3550"),
    ("AAPL", "150", None, "USD", "150"),
])
def test_a_cost_reads_as_stated_or_by_its_size(symbol, stored, stated, currency, cost):
    row = holding_in_dollars({
        "symbol": symbol, "currency": currency, "average_cost": Decimal(stored), "stated_cost": stated and Decimal(stated),
    })
    assert row == {"symbol": symbol, "currency": "USD", "average_cost": Decimal(cost)}


def test_an_old_corn_wakeup_reads_in_dollars_where_finance_does_not_run(without_finance):
    assert normalize({"kind": "price", "symbol": "ZCUSX", "price_kind": "above", "price_value": 440})["price_value"] == 4.4
