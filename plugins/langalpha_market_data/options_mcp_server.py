#!/usr/bin/env python3
"""Options Data MCP Server.

Provides options contracts, OHLCV price data, and delayed snapshots via MCP.

Design goals:
- Standard agent-facing envelope (see mcp_servers/AGENT_CONTRACT.md)
- Complements native get_options_chain tool (which returns pre-formatted markdown)
- LangAlpha Data only (no FMP fallback)

Tools:
- get_options_chain: list options contracts with filters
- get_options_prices: historical OHLCV bars for an options contract
- get_options_snapshot: session prices, greeks, IV and open interest

Currency and timezone are derived from the UNDERLYING instrument via
market_protocol (US options: USD / America/New_York).
"""

# NOTE: Tool docstrings in this file are hand-tuned agent prompt surface (parsed
# into agent prompts and generated sandbox wrappers) and are content-pinned by
# tests/unit/mcp_servers/test_agent_contract.py. Read mcp_servers/AGENT_CONTRACT.md
# before editing; intentional changes must regenerate agent_docstring_lock.json.

from __future__ import annotations

try:
    import _bootstrap  # noqa: F401 - put the repository root on sys.path
except ModuleNotFoundError:  # imported as a package module (tests)
    from mcp_servers import _bootstrap  # noqa: F401

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone as _tz
from typing import Annotated, Any, Literal, Optional

from pydantic import Field

from data_client.langalpha_data.option_snapshots import snapshot_row
from market_protocol.calendars import get_calendar, prebuild_calendars
from data_client.normalize import listing_currency
from data_client.langalpha_data import (
    close_langalpha_data_mcp_client,
    get_langalpha_data_mcp_client,
)
from market_protocol import market_of, to_canonical, to_display

try:
    from _envelope import (
        CANONICAL_INTERVALS,
        error_from_exception,
        error_from_upstream,
        make_error,
        make_response,
        limit_error,
        resolve_interval,
    )
except ModuleNotFoundError:  # imported as a package module (tests)
    from mcp_servers._envelope import (
        CANONICAL_INTERVALS,
        error_from_exception,
        error_from_upstream,
        make_error,
        make_response,
        limit_error,
        resolve_interval,
    )

from mcp_servers._dates import DateBoundError, daily_days

from mcp_servers._inputs import READ_ONLY, Ticker
from data_client.market_units import bar_output
from mcp_servers._market import NormalizedMarketServer
from mcp_servers._schemas import (
    BOOL,
    RECORDS,
    STR,
    TRUNCATED,
    described,
    market_envelope_schema,
    output_model,
)


# ---------------------------------------------------------------------------
# Client
# ---------------------------------------------------------------------------

_langalpha_data = get_langalpha_data_mcp_client()

# The LangAlpha Data option aggregates endpoint serves the full canonical vocab.
OptionInterval = Annotated[str, Field(json_schema_extra={"enum": list(CANONICAL_INTERVALS)})]


@asynccontextmanager
async def _lifespan(app):
    # Snapshot rows are dated on the XNYS calendar, whose first build takes
    # seconds; build it off the event loop before a snapshot needs it.
    warm = asyncio.create_task(asyncio.to_thread(prebuild_calendars, ("XNYS",)))
    try:
        yield
    finally:
        warm.cancel()
        await close_langalpha_data_mcp_client()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _underlying_context(
    options_ticker: str,
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Resolve the option's underlying → ``(display, currency, timezone)``.

    OCC layout is ``[O:]<root><YYMMDD><C|P><strike*8>``; the root is everything
    before the trailing 15 chars. Currency/timezone come from the underlying's
    canonical instrument (US options → USD / America/New_York). Returns Nones
    when the root cannot be parsed or resolved.
    """
    t = options_ticker.strip().upper()
    if t.startswith("O:"):
        t = t[2:]
    if len(t) <= 15:
        return None, None, None
    root = t[:-15]
    if not root.isalnum():
        return None, None, None
    try:
        ref = to_canonical(root)
        return to_display(ref), listing_currency(ref), ref.tz
    except Exception:  # noqa: BLE001
        return root, None, None


def _contract_row(row: dict) -> dict:
    """Pass a chain or snapshot symbol straight to the prices tool."""
    return {**row, "symbol": row["ticker"]} if row.get("ticker") else row


def _langalpha_data_error(result: dict, **context: Any) -> dict:
    """Contract error envelope from a LangAlpha Data client error dict."""
    return error_from_upstream(
        result.get("error", "LangAlpha Data request failed"), retry_after=result.get("retry_after"), **context
    )


# ---------------------------------------------------------------------------
# MCP server + tools
# ---------------------------------------------------------------------------

mcp = NormalizedMarketServer("OptionsMCP", lifespan=_lifespan)


_OUT_GET_OPTIONS_CHAIN = output_model(
    "GetOptionsChainOut",
    market_envelope_schema(
        RECORDS,
        frame=("symbol", "currency", "timezone"),
        echo={
            "underlying_ticker": STR,
            "truncated": described(BOOL, "Present and true if more contracts match than limit."),
        },
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_options_chain(
    symbol: Ticker,
    contract_type: Optional[Literal["call", "put"]] = None,
    expiration_date_gte: Optional[str] = None,
    expiration_date_lte: Optional[str] = None,
    strike_min: Optional[float] = None,
    strike_max: Optional[float] = None,
    limit: Annotated[int, Field(json_schema_extra={"minimum": 1, "maximum": 1000})] = 20,
) -> _OUT_GET_OPTIONS_CHAIN:
    """List an underlying's options contracts; use to find contract tickers.

    US-listed underlyings only; a listing on a known non-US venue is refused.

    Args:
        symbol: Underlying stock ticker, e.g. "AAPL".
        contract_type: "call" or "put" (default: both).
        expiration_date_gte: Min expiration "YYYY-MM-DD".
        expiration_date_lte: Max expiration "YYYY-MM-DD".
        strike_min: Min strike price.
        strike_max: Max strike price.
        limit: Max contracts (default 20, max 1000).

    Returns:
        dict: {symbol, underlying_ticker, currency?, timezone, count, data, units,
        source, truncated?}. data: list of {symbol (OCC contract), contract_type,
        expiration_date, strike_price, shares_per_contract, primary_exchange};
        strike_price in `currency` major units. truncated: true if more
        contracts match than limit. On error: {error: <code>, detail}.
    """
    if refused := limit_error(limit, 1000, symbol=symbol):
        return refused
    try:
        ref = to_canonical(symbol)
        display, currency, timezone = to_display(ref), listing_currency(ref), ref.tz
    except Exception:  # noqa: BLE001
        ref, display, currency, timezone = None, symbol, None, None

    # LangAlpha Data lists US contracts only, so a listing it does not cover would
    # read as one with no options. A venue the protocol does not know stays.
    if ref is not None and market_of(ref) not in ("us", "other"):
        return make_error(
            "invalid_argument",
            f"Options chains cover US-listed underlyings only; {display} is not one.",
            symbol=display,
        )

    if not await _langalpha_data.ensure():
        return make_error(
            "client_unavailable",
            "Options data needs LangAlpha Data, which is not configured on this deployment.",
            symbol=display,
        )

    result = await _langalpha_data.fetch_options_chain(
        symbol,
        contract_type=contract_type,
        expiration_date_gte=expiration_date_gte,
        expiration_date_lte=expiration_date_lte,
        strike_price_gte=strike_min,
        strike_price_lte=strike_max,
        limit=limit,
    )
    if "error" in result:
        return _langalpha_data_error(result, symbol=display)

    return make_response(
        [_contract_row(row) for row in result.get("results", [])],
        source="langalpha-data",
        symbol=display,
        currency=currency,
        timezone=timezone,
        truncated=result.get("truncated", False),
        underlying_ticker=display,
    )


_OUT_GET_OPTIONS_PRICES = output_model(
    "GetOptionsPricesOut",
    market_envelope_schema(
        RECORDS,
        frame=("symbol", "interval", "currency", "timezone"),
        echo={"truncated": TRUNCATED},
    ),
)


@mcp.tool(annotations=READ_ONLY)
async def get_options_prices(
    symbol: Annotated[str, Field(examples=["O:AAPL260618C00220000"])],
    start_date: Annotated[str, Field(examples=["2026-06-01"])],
    end_date: Annotated[str, Field(examples=["2026-06-05"])],
    interval: OptionInterval = "1day",
) -> _OUT_GET_OPTIONS_PRICES:
    """Fetch OHLCV bars for one options contract.

    Intervals: 1min|5min|15min|30min|1hour|4hour|1day|1week|1month (aliases like
    "1d"/"daily" accepted).

    Args:
        symbol: OCC contract ticker, e.g. "O:AAPL260618C00220000".
        start_date: Start date "YYYY-MM-DD".
        end_date: End date "YYYY-MM-DD".
        interval: One of the intervals above.

    Returns:
        dict: {symbol, interval, currency, timezone, count, data, units, source,
        truncated?}. symbol echoes the contract ticker; currency/timezone are the
        underlying's. data: list of {date, open, high, low, close, volume}
        ascending (oldest first); date exchange-local "YYYY-MM-DD[THH:MM:SS]";
        prices in `currency` major units. truncated: true if a size cap cut the
        oldest bars. On error: {error: <code>, detail}.
    """
    opt = symbol.strip()
    _underlying, currency, timezone = _underlying_context(opt)

    canonical, err = resolve_interval(interval, CANONICAL_INTERVALS, symbol=opt)
    if err is not None:
        return err

    # Bounds are read as the price tools read them, so a reversed or unreadable
    # one is refused in their words rather than by the vendor.
    try:
        daily_days(start_date, end_date)
    except DateBoundError as e:
        return error_from_exception(
            e, "Options prices fetch failed.", symbol=opt, interval=canonical
        )

    if not await _langalpha_data.ensure():
        return make_error(
            "client_unavailable",
            "Options data needs LangAlpha Data, which is not configured on this deployment.",
            symbol=opt,
        )

    result = await _langalpha_data.fetch_options_prices(
        opt, from_date=start_date, to_date=end_date, interval=canonical,
    )
    if isinstance(result, dict):
        return _langalpha_data_error(result, symbol=opt, interval=canonical)

    data = list(reversed(result.bars))  # normalize_bars is descending → ascending
    response = make_response(
        data,
        source="langalpha-data",
        symbol=opt,
        interval=canonical,
        currency=currency,
        timezone=timezone,
        truncated=result.truncated,
    )
    return bar_output("get_options_prices", response)


_OUT_GET_OPTIONS_SNAPSHOT = output_model(
    "GetOptionsSnapshotOut",
    market_envelope_schema(RECORDS, frame=("currency", "timezone")),
)


@mcp.tool(annotations=READ_ONLY)
async def get_options_snapshot(
    symbols: Annotated[list[str], Field(examples=[["O:AAPL280121C00200000"]])],
) -> _OUT_GET_OPTIONS_SNAPSHOT:
    """Options snapshots: session prices, greeks, IV and open interest.

    Args:
        symbols: OCC contracts, e.g. ["O:AAPL260618C00220000"].

    Returns:
        dict: {currency?, timezone?, count, data, units, source}. data: list of
        {symbol (OCC contract), name, market_status, session, greeks, implied_volatility,
        open_interest, break_even_price, underlying_asset, last_quote,
        last_trade}, keys if known.
        session: OHLCV, change, change_fraction, timeframe ("DELAYED": 15 min), last_updated
        (feed time), stale. If stale, close, change and volume belong to the
        last_updated day. Undated sessions may be older. Volume counts
        contracts. greeks {delta, gamma, theta, vega}.
        IV is a fraction (0.25 = 25%). underlying_asset {ticker, price,
        last_updated, timeframe}. Times exchange-local "YYYY-MM-DDTHH:MM:SS";
        prices in `currency` major units. On error: {error: <code>, detail}.
    """
    if isinstance(symbols, str):  # Legacy positional calls
        symbols = symbols.split(",")
    tickers = [t.strip() for t in symbols if t.strip()]
    if not tickers:
        return make_error("invalid_argument", "Pass at least one OCC contract in symbols.")

    if not await _langalpha_data.ensure():
        return make_error(
            "client_unavailable",
            "Options data needs LangAlpha Data, which is not configured on this deployment.",
            symbols=tickers,
        )

    # Currency/timezone only when the batch shares a single underlying identity.
    contexts = [_underlying_context(t) for t in tickers]
    currencies = {c for (_d, c, _tz) in contexts if c}
    timezones = {tz for (_d, _c, tz) in contexts if tz}
    currency = next(iter(currencies)) if len(currencies) == 1 else None
    timezone = next(iter(timezones)) if len(timezones) == 1 else None

    result = await _langalpha_data.fetch_options_snapshot(tickers)
    if "error" in result:
        return _langalpha_data_error(result, symbols=tickers)

    # A call during the startup warm-up must not build the calendar on the loop.
    await asyncio.to_thread(get_calendar, "XNYS")
    now = datetime.now(_tz.utc)
    return make_response(
        [_contract_row(snapshot_row(row, now)) for row in result.get("data", [])],
        source="langalpha-data",
        currency=currency,
        timezone=timezone,
    )


if __name__ == "__main__":
    mcp.run(transport="stdio")
