"""The unit of a price automation's levels, as stored and as shown.

A level on a commodity quoted in US cents is stored with ``"unit": "USD"``. One
without it was saved while the app showed cents as dollars, or by an earlier
build, and is read by its size (``market_protocol.cents_levels``). Neither the
unit nor the rule is shown.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from market_protocol.cents_levels import level_in_dollars, quoted_in_cents

_LEVELS = ("price_above", "price_below")
_UNIT = "unit"


def _each_level(config: Any, change: Callable[[str, dict[str, Any]], dict[str, Any]]) -> Any:
    """*config* with *change* made to each price condition on a commodity quoted in cents."""
    if not isinstance(config, dict) or not quoted_in_cents(symbol := config.get("symbol")):
        return config
    conditions = config.get("conditions")
    if not isinstance(conditions, list):
        return config
    return {**config, "conditions": [
        change(symbol, c) if isinstance(c, dict) and c.get("type") in _LEVELS else c for c in conditions
    ]}


def saved(config: Any) -> Any:
    """A config as written, its levels marked as the dollars they are given in."""
    return _each_level(config, lambda _, c: {**c, _UNIT: "USD"})


def shown(config: Any) -> Any:
    """A stored config with its levels in dollars, as the monitor compares them."""

    def in_dollars(symbol: str, condition: dict[str, Any]) -> dict[str, Any]:
        level = {k: v for k, v in condition.items() if k != _UNIT}
        if _UNIT not in condition:
            try:
                level["value"] = level_in_dollars(symbol, float(level["value"]))
            except (KeyError, TypeError, ValueError):
                pass
        return level

    return _each_level(config, in_dollars)
