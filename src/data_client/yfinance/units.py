"""Yahoo quote denominations shared by native and sandbox tools."""

from __future__ import annotations

_MINOR_PLACES = 2
_MAJOR = {"GBX": "GBP", "ZAC": "ZAR", "ILA": "ILS"}


def minor_unit(code: str | None) -> tuple[str, int] | None:
    """Return the major currency and divisor for a declared minor unit."""
    if not isinstance(code, str):
        return None
    # GBp is pence but GBP is pounds. Only fold case on unambiguous codes.
    major = "GBP" if code == "GBp" else _MAJOR.get(code.upper())
    return (major, 10**_MINOR_PLACES) if major else None


def price_places(currency: str | None, fallback: int) -> int:
    """A venue default only applies when Yahoo did not name the quote unit."""
    if not isinstance(currency, str) or not currency:
        return fallback
    return _MINOR_PLACES if minor_unit(currency) else 0
