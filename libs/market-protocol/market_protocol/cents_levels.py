"""Price levels stored in US cents, read in the dollars their quotes come in.

A commodity FMP quotes in cents (corn, coffee, hogs) was once shown as that many
dollars, so an alert or a holding's cost from then says 440 for corn at $4.40.
A stored row does not say which it is, but its size does: from 1995 to 2026 no
code's lowest price in cents came within nine times its highest in dollars.
Only a row that does not say its unit is read through here. A level written with
its unit is never guessed at, however large.
"""

from __future__ import annotations

from decimal import Decimal
from types import MappingProxyType
from typing import Any, Mapping, TypeVar

from .symbology import MINOR_UNIT_PLACES, to_canonical, to_major_units

CENTS = "USX"

# The level from which a number is cents: midway, by ratio, between the code's
# highest price in dollars and its lowest in cents.
_CENTS_FROM: Mapping[str, float] = MappingProxyType({
    "ZCUSX": 40, "ZSUSX": 85, "KEUSX": 60, "ZOUSX": 28, "ZLUSX": 3.5,
    "KCUSX": 14, "SBUSX": 1.2, "CTUSX": 8, "OJUSX": 17,
    "LEUSX": 12, "GFUSX": 14, "HEUSX": 5.5,
})

Level = TypeVar("Level", float, Decimal)


def _cents_from(symbol: Any) -> float | None:
    """The cut for *symbol* in any spelling its quotes are fetched by (``ZCUSX.US``)."""
    if not isinstance(symbol, str) or CENTS not in symbol.upper():
        return None
    try:
        ref = to_canonical(symbol)
    except ValueError:
        return None
    return _CENTS_FROM.get(ref.symbol) if ref.display_unit == CENTS else None


def quoted_in_cents(symbol: Any) -> bool:
    return _cents_from(symbol) is not None


def level_in_dollars(symbol: Any, value: Level) -> Level:
    """*value*, whose unit is unknown, in dollars where its size says cents for
    *symbol*, else as given. Not for a value already read: a large one would
    be divided again."""
    cut = _cents_from(symbol)
    if cut is None or not value >= cut:
        return value
    places = MINOR_UNIT_PLACES[CENTS]
    return value.scaleb(-places) if isinstance(value, Decimal) else to_major_units(value, places)
