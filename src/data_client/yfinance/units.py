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


def major_currency(code: str | None) -> str | None:
    """The currency of a price after scaling, never the issuer's reporting currency."""
    if not isinstance(code, str) or len(code) != 3 or not code.isascii() or not code.isalpha():
        return None
    minor = minor_unit(code)
    return minor[0] if minor else code.upper()


def price_places(currency: str | None, fallback: int) -> int:
    """A venue default only applies when Yahoo did not name the quote unit."""
    if not isinstance(currency, str) or not currency:
        return fallback
    return _MINOR_PLACES if minor_unit(currency) else 0
