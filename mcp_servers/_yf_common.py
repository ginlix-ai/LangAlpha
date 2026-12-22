"""Shared helpers for the yfinance MCP servers.

Synced into sandboxes as a sibling module — keep imports limited to stdlib,
pandas, and market_protocol.
"""

from __future__ import annotations

import math
from datetime import date, tzinfo
from typing import Optional

import pandas as pd
from market_protocol import (
    AssetClass,
    InstrumentRef,
    is_family_index,
    to_canonical,
    to_display,
    vendor_symbol,
)
from market_protocol.symbology import UNKNOWN_MIC

from mcp_servers._envelope import make_error


class _CookieCacheWithA3:
    """yfinance's cookie cache, less an entry without the ``A3`` cookie.

    yfinance reads the cached cookie's ``A3`` without checking it is there, so
    one saved without it fails every request in every later process with
    ``KeyError: 'A3'``; a sandbox keeps its home, so that is every yfinance
    tool in the workspace for good. Such an entry reads as a miss and is
    deleted, which also clears it for code that imports yfinance itself. The
    cache stays: yfinance refetches the cookie on every request without it.
    """

    checks_a3 = True

    def __init__(self, inner):
        self._inner = inner

    def lookup(self, strategy):
        entry = self._inner.lookup(strategy)
        try:
            next(iter(entry["cookie"].values()))["/"]["A3"]
        except (TypeError, KeyError, StopIteration, AttributeError):
            if entry is not None:
                self._inner.store(strategy, None)  # a None store deletes the row
            return None
        return entry

    def store(self, strategy, cookie):
        self._inner.store(strategy, cookie)


def guard_cookie_cache() -> None:
    try:
        from yfinance import cache
        current = cache.get_cookie_cache()
        if not getattr(current, "checks_a3", False):
            cache._CookieCacheManager._Cookie_cache = _CookieCacheWithA3(current)
    except (ImportError, AttributeError):
        pass  # a release that moved the cache; the load it guards moved with it


guard_cookie_cache()


# Minor-unit quote currencies yfinance may declare → (major ISO 4217, divisor).
# Keyed on the spelling Yahoo reports (case-sensitive); a case-insensitive
# fallback covers casing drift, except where lowercasing would collide with
# the major code. e.g. LSE quotes arrive in pence ("GBp"), while "GBP" is pounds.
_MINOR_UNITS = {
    "GBp": ("GBP", 100),
    "GBX": ("GBP", 100),
    "ZAc": ("ZAR", 100),
    "ILA": ("ILS", 100),
}
_MINOR_UNITS_CI = {
    code.lower(): conv
    for code, conv in _MINOR_UNITS.items()
    if code.lower() != conv[0].lower()
}


def minor_unit(code: Optional[str]) -> Optional[tuple[str, int]]:
    """(major ISO 4217, divisor) if ``code`` is a minor-unit currency, else None."""
    if not isinstance(code, str):
        return None
    return _MINOR_UNITS.get(code) or _MINOR_UNITS_CI.get(code.lower())


def yfinance_symbol(ref: InstrumentRef) -> str:
    """Yahoo's spelling: ``^GSPC`` for a family index, ``600519.SS``, ``EURUSD=X`` for FX."""
    if is_family_index(ref):
        return f"^{vendor_symbol(ref)}"
    if ref.asset_class is AssetClass.FX:
        return f"{ref.symbol.replace('-', '')}=X"
    return vendor_symbol(ref)


def boundary(ticker: str) -> tuple[str, str, Optional[str]]:
    """Resolve an agent-supplied ticker at the protocol boundary.

    Returns ``(display_symbol, yfinance_symbol, price_currency)``. Falls back to
    the upper-cased raw ticker when the symbol cannot be canonicalized. A venue
    the protocol does not know resolves to the US default home, so its listing
    has no currency here rather than USD.
    """
    try:
        ref = to_canonical(ticker)
        currency = None if ref.mic == UNKNOWN_MIC else ref.price_currency
        return to_display(ref), yfinance_symbol(ref), currency
    except Exception:  # noqa: BLE001
        cleaned = (ticker or "").strip().upper()
        return cleaned, cleaned, None


def unique_tickers(tickers: list[str]) -> list[str]:
    """One read per output key, retaining the first spelling for retries."""
    unique: dict[str, str] = {}
    for ticker in tickers:
        unique.setdefault(boundary(ticker)[0], ticker)
    return list(unique.values())


def safe_detail(action: str, exc: Exception) -> str:
    """Sanitized error detail — names the operation and exception type only."""
    return f"{action} failed via yfinance ({type(exc).__name__})."


def yahoo_error(action: str, exc: Exception, **context) -> dict:
    from yfinance.exceptions import YFRateLimitError

    code = "rate_limited" if isinstance(exc, YFRateLimitError) else "upstream_error"
    return make_error(code, safe_detail(action, exc), **context)


def parse_day(value: str) -> date:
    """Yahoo accepts calendar dates, not all spellings supported by fromisoformat."""
    day = date.fromisoformat(value)
    if day.isoformat() != value:
        raise ValueError("Expected YYYY-MM-DD")
    return day


def format_datetime(value) -> str:
    """YYYY-MM-DD for dates, YYYY-MM-DDTHH:MM:SS for datetimes with a time."""
    if hasattr(value, "hour"):
        if value.hour or value.minute or value.second:
            return value.strftime("%Y-%m-%dT%H:%M:%S")
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d")
    return str(value)


def income_statement(stock, quarterly: bool) -> pd.DataFrame:
    """The stock's income statement, its top line always under "Total Revenue".

    Yahoo stopped publishing ``TotalRevenue`` (late 2026) and carries the same
    figure as ``OperatingRevenue``, so a period without the one takes the other.
    Agent code indexes the row by the name the tool docstrings promise.
    """
    df = stock.quarterly_income_stmt if quarterly else stock.income_stmt
    if df is None or df.empty or "Operating Revenue" not in df.index:
        return df
    operating = df.loc["Operating Revenue"]
    if "Total Revenue" in df.index:
        filled = df.loc["Total Revenue"].fillna(operating)
    else:
        filled = operating
    df = df.copy()
    df.loc["Total Revenue"] = filled
    return df


def serialize_records(df: pd.DataFrame) -> list[dict]:
    """DataFrame → list of dicts with snake_case keys, preserving row order."""
    if df is None or df.empty:
        return []
    df = df.reset_index() if not isinstance(df.index, pd.RangeIndex) else df.copy()
    records = df.to_dict(orient="records")
    cleaned = []
    for rec in records:
        clean_rec = {}
        for key, value in rec.items():
            clean_key = (
                str(key)
                .lower()
                .replace(" ", "_")
                .replace("(%)", "_pct")
                .replace("%", "pct")
                .replace("(", "")
                .replace(")", "")
            )
            clean_rec[clean_key] = clean_value(value)
        cleaned.append(clean_rec)
    return cleaned


def clean_value(obj):
    """Recursively normalize datetimes, time zones and missing values (NaT/NaN/inf) for JSON."""
    if isinstance(obj, dict):
        return {k: clean_value(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [clean_value(item) for item in obj]
    try:
        # NaT/NaN/None first — pd.NaT has isoformat but strftime raises on it.
        if pd.isna(obj):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(obj, float) and math.isinf(obj):
        return None
    if hasattr(obj, "isoformat"):
        return format_datetime(obj)
    if isinstance(obj, tzinfo):
        # Yahoo's market status carries one (``tz``); its name is what JSON can hold.
        return str(obj)
    return obj
