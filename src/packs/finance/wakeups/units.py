"""The unit of a price wakeup's prices, as stored.

``price_unit`` is ``USD`` on a row whose prices are in dollars, for a commodity
quoted in US cents. A row without it was set by an earlier build, and its
prices are read by their size (``market_protocol.cents_levels``).
"""

from __future__ import annotations

from typing import Any

from market_protocol.cents_levels import level_in_dollars, quoted_in_cents


def in_dollars(row: dict[str, Any]) -> dict[str, Any]:
    """*row* with its prices in dollars and marked so; a % move is no price."""
    symbol = row.get("symbol")
    if row.get("price_unit") is not None or not quoted_in_cents(symbol):
        return row
    prices = ["armed_price", "fired_price"]
    if row.get("price_kind") in ("above", "below"):
        prices.append("price_value")
    read = {key: level_in_dollars(symbol, row[key]) for key in prices if row.get(key) is not None}
    return {**row, **read, "price_unit": "USD"}
