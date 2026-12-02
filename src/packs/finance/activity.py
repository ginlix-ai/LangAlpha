"""The user's holdings, as the Chief of Staff's ``<activity>`` block lists them.

Positions with their cost and no price, as the block's other sections carry
no clock: a quote would file a row on almost every turn while the market is
open.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from src.packs.finance.database.portfolio import get_user_portfolio
from src.tools.secretary.activity import one_line

HOLDINGS = 20


async def holdings_section(user_id: str) -> str:
    """The section; raises when the read fails."""
    return render_holdings(await get_user_portfolio(user_id))


def render_holdings(holdings: list[dict[str, Any]]) -> str:
    """The section's text, ``""`` with no holdings."""
    if not holdings:
        return ""
    largest = _largest_holdings(holdings)
    return (
        "Holdings by currency, largest cost basis first "
        f"({len(largest)} of {len(holdings)}): "
        + "; ".join(_holding(h) for h in largest)
    )


def _largest_holdings(holdings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Up to ``HOLDINGS`` positions, grouped by currency, largest basis first.

    Bases in different currencies do not compare, so the cap takes each
    currency's largest in turn rather than whichever currency sorts first,
    which would drop a whole currency from a long portfolio.
    """
    ordered = sorted(holdings, key=_holding_order)
    depth: dict[str, int] = {}
    places = []  # (how many of its currency rank above it, its position)
    for position, holding in enumerate(ordered):
        currency = _currency(holding)
        places.append((depth.get(currency, 0), position))
        depth[currency] = depth.get(currency, 0) + 1
    kept = sorted(position for _, position in sorted(places)[:HOLDINGS])
    return [ordered[position] for position in kept]


def _holding_order(holding: dict[str, Any]) -> tuple[str, Decimal, str]:
    # The rendered text last: it leads with the symbol and settles any tie, so
    # equal rows read the same whatever order the portfolio came back in.
    basis = _decimal(holding.get("quantity")) * _decimal(holding.get("average_cost"))
    return _currency(holding), -basis, _holding(holding)


def _currency(holding: dict[str, Any]) -> str:
    return str(holding.get("currency") or "")


def _holding(holding: dict[str, Any]) -> str:
    return f"{one_line(holding.get('symbol'), 24)} {holding_position(holding)}"


def holding_position(holding: dict[str, Any]) -> str:
    """``qty @ cost CURRENCY``, the cost in the holding's own currency and left
    out when none is on record. The insight prompt lists holdings this way too."""
    text = _number(holding.get("quantity"))
    cost = holding.get("average_cost")
    if cost is not None:
        text += f" @ {_number(cost)}"
        if holding.get("currency"):
            text += f" {one_line(holding['currency'], 8)}"
    return text


def _decimal(value: Any) -> Decimal:
    return Decimal(str(value)) if value is not None else Decimal(0)


def _number(value: Any) -> str:
    return format(_decimal(value).normalize(), "f")
