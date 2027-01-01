"""Shared helpers for the yfinance MCP servers.

Synced into sandboxes alongside data_client and market_protocol.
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

# Imported for its effect: it puts the A3 guard on yfinance's cookie cache.
from data_client.yfinance import yahoo as _yahoo  # noqa: F401
from data_client.yfinance.units import minor_unit as minor_unit
from mcp_servers._envelope import make_error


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
