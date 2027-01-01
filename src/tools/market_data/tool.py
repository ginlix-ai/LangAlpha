"""
LangChain tool wrappers for market data operations.

This module provides @tool decorated functions that serve as the LangChain interface.
The actual business logic is in the per-tool modules beside it.
"""

# NOTE: Tool docstrings in this file are hand-tuned agent prompt surface (the
# agent's call-time decision aid) and are content-pinned by
# tests/unit/mcp_servers/test_agent_contract.py. Read the direct-tool paragraph of
# mcp_servers/AGENT_CONTRACT.md before editing; intentional changes must
# regenerate agent_docstring_lock.json.

from typing import Any, Dict, List, Literal, Optional, Tuple, Union

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import tool
from pydantic import AliasChoices, BaseModel, Field, field_validator

from src.data_client.market_units import market_output

from ._shared import names_fallbacks
from .company import fetch_company_overview
from .market_overview import fetch_market_overview
from .prices import fetch_daily_prices
from .quotes import fetch_market_movers, fetch_options_chain, fetch_quote
from .screener import fetch_stock_screener


def _overview_rows(card: dict) -> dict:
    """Give every index the same paths in the unit map, regardless of the basket."""
    indices = card.pop("indices", {}).get("indices", {})
    rows = []
    for symbol, fields in indices.items():
        row = {**fields, "symbol": symbol}
        if row.get("chart_ohlcv") is row.get("ohlcv"):
            row.pop("chart_ohlcv", None)
        rows.append(row)
    sectors = card.pop("sectors", {})
    if sectors:
        if "error" in sectors:
            card["sector_error"] = sectors["error"]
        card["sector_date"] = sectors.get("date")
        card["sectors_in_progress"] = sectors.get("in_progress", False)
    return {"indices": rows, "sectors": sectors.get("sectors", [])}


def _output(tool_name: str, artifact: dict) -> dict:
    """Store histories once. Quote and company cards still read display fields."""
    if not artifact or "error" in artifact:
        return artifact
    card = artifact.copy()
    if tool_name == "get_daily_prices":
        rows = {"ohlcv": card.pop("ohlcv", []), "stats": card.pop("stats", {})}
        # Only a finer-grained chart has a separate time series.
        if card.get("chart_ohlcv") is rows["ohlcv"]:
            del card["chart_ohlcv"]
        if card.get("price_currency"):
            card["currency"] = card["price_currency"]
    elif tool_name in {"get_options_chain", "screen_stocks", "get_market_movers"}:
        rows = card.pop("results", [])
        if tool_name == "get_options_chain":
            rows = [{**row, "symbol": row["ticker"]} if row.get("ticker") else row for row in rows]
    elif tool_name == "get_market_overview":
        rows = _overview_rows(card)
    elif tool_name == "get_quote":
        rows = card.get("quotes", [])
    else:
        rows = artifact
    if "assetClass" in card:
        card["asset_class"] = card["assetClass"]
    return market_output(tool_name, {**card, "data": rows})


# The first spelling is the public schema. Old transcripts and callers can
# replay a prior spelling, but competing values must never lose a filter.
class DailyPricesArgs(BaseModel, extra="forbid"):
    symbol: str = Field(validation_alias=AliasChoices("symbol", "ticker"))
    start_date: str | None = Field(None, validation_alias=AliasChoices("start_date", "from_date"))
    end_date: str | None = Field(None, validation_alias=AliasChoices("end_date", "to_date"))
    limit: int | None = Field(None, ge=1)


class QuoteArgs(BaseModel, extra="forbid"):
    symbols: list[str] = Field(validation_alias=AliasChoices("symbols", "tickers"))
    asset_class: Literal["stock", "index"] = Field("stock", validation_alias=AliasChoices("asset_class", "asset_type"))

    @field_validator("asset_class", mode="before")
    @classmethod
    def _singular(cls, value):
        return {"stocks": "stock", "indices": "index"}.get(value, value) if isinstance(value, str) else value


class OptionsChainArgs(BaseModel, extra="forbid"):
    symbol: str = Field(
        validation_alias=AliasChoices("symbol", "underlying", "underlying_symbol", "underlying_ticker", "ticker")
    )
    contract_type: Literal["call", "put"] | None = Field(
        None, validation_alias=AliasChoices("contract_type", "option_type")
    )
    expiration_date_gte: str | None = None
    expiration_date_lte: str | None = None
    strike_min: float | None = Field(None, validation_alias=AliasChoices("strike_min", "strike_price_gte", "min_strike"))
    strike_max: float | None = Field(None, validation_alias=AliasChoices("strike_max", "strike_price_lte", "max_strike"))
    limit: int = Field(20, ge=1, le=1000)


@tool(args_schema=DailyPricesArgs, response_format="content_and_artifact")
@names_fallbacks
async def get_daily_prices(
    symbol: str,
    config: RunnableConfig,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    limit: Optional[int] = None,
) -> Tuple[Union[List[Dict[str, Any]], str], Dict[str, Any]]:
    """
    Historical daily OHLCV bars for one stock — for price history, trends, returns,
    and charting.

    Args:
        symbol: US "AAPL", A-share "600519.SH", HK "0700.HK".
        start_date: Start "YYYY-MM-DD" (optional).
        end_date: End "YYYY-MM-DD" (optional).
        limit: Max records when no date range is given (default 60 trading days).
    """
    content, artifact = await fetch_daily_prices(
        symbol, start_date, end_date, limit, config=config
    )
    return content, _output("get_daily_prices", artifact)


@tool(response_format="content_and_artifact")
@names_fallbacks
async def get_company_overview(
    symbol: str,
    config: RunnableConfig,
) -> Tuple[str, Dict[str, Any]]:
    """
    Full investment snapshot for one company — quote, financial health, analyst
    consensus, earnings, and revenue segmentation.

    Args:
        symbol: US "AAPL", A-share "600519.SH", HK "0700.HK".
    """
    content, artifact = await fetch_company_overview(symbol, config=config)
    return content, _output("get_company_overview", artifact)


@tool(args_schema=QuoteArgs, response_format="content_and_artifact")
@names_fallbacks
async def get_quote(
    symbols: List[str],
    config: RunnableConfig,
    asset_class: Literal["stock", "index"] = "stock",
) -> Tuple[str, Dict[str, Any]]:
    """
    Real-time quotes only — cheap and fast. Call it freely whenever you need the
    current price, including a re-check right before stating a price in your answer.

    Args:
        symbols: Up to 20 tickers — US "NVDA", A-share "600519.SH", HK "0700.HK".
        asset_class: "stock" (default) or "index" for index symbols like "^GSPC".
    """
    asset_type = "indices" if asset_class == "index" else "stocks"
    content, artifact = await fetch_quote(symbols, asset_type=asset_type, config=config)
    return content, _output("get_quote", artifact)


@tool(response_format="content_and_artifact")
@names_fallbacks
async def get_market_overview(
    config: RunnableConfig,
    region: str = "us",
    indices: Optional[List[str]] = None,
    date: Optional[str] = None,
) -> Tuple[str, Dict[str, Any]]:
    """
    Market snapshot for a region on a single trading day — index closes with
    day moves, plus daily sector performance for the US. Defaults to the
    latest trading day; pass a date to reconstruct that day's market picture.

    Args:
        region: "us" (default), "cn", "hk", "jp", "uk", "eu", or "global".
            Sector breakdown is US only.
        indices: Explicit index symbols overriding the region basket (e.g. ["^VIX"]).
        date: Snapshot date in YYYY-MM-DD format (default: latest trading day).
            A non-trading date falls back to the prior trading day.
    """
    content, artifact = await fetch_market_overview(
        region=region, indices=indices, date=date, config=config
    )
    return content, _output("get_market_overview", artifact)


@tool(response_format="content_and_artifact")
@names_fallbacks
async def screen_stocks(
    market_cap_more_than: Optional[float] = None,
    market_cap_lower_than: Optional[float] = None,
    price_more_than: Optional[float] = None,
    price_lower_than: Optional[float] = None,
    volume_more_than: Optional[float] = None,
    volume_lower_than: Optional[float] = None,
    beta_more_than: Optional[float] = None,
    beta_lower_than: Optional[float] = None,
    dividend_more_than: Optional[float] = None,
    dividend_lower_than: Optional[float] = None,
    sector: Optional[str] = None,
    industry: Optional[str] = None,
    exchange: Optional[str] = None,
    country: Optional[str] = None,
    is_etf: Optional[bool] = None,
    is_fund: Optional[bool] = None,
    is_actively_trading: Optional[bool] = None,
    limit: int = 50,
) -> Tuple[Union[str, List[Dict[str, Any]]], Dict[str, Any]]:
    """
    Screen/discover stocks by market cap, price, volume, beta, dividend, sector,
    industry, exchange and country via the FMP company screener. Funds and ETFs
    are left out unless is_etf or is_fund is True.
    Thresholds compare in each listing's own currency (yen on a JP screen), and
    London prices and dividends in pence.

    Args:
        market_cap_more_than: e.g. 1e9 for $1B on a US listing.
        dividend_more_than, dividend_lower_than: Annual dividend per share, not a yield.
        sector: e.g. "Technology", "Healthcare", "Financial Services".
        industry: e.g. "Software", "Biotechnology".
        exchange: e.g. "NASDAQ", "NYSE", "AMEX".
        country: Issuer's domicile, e.g. "US", "CN", "GB"; keeps its listings on
            that country's own exchanges. For listings abroad (ADRs), pass exchange.
        limit: Max results (default 50).
    """
    content, artifact = await fetch_stock_screener(
        market_cap_more_than=market_cap_more_than,
        market_cap_lower_than=market_cap_lower_than,
        price_more_than=price_more_than,
        price_lower_than=price_lower_than,
        volume_more_than=volume_more_than,
        volume_lower_than=volume_lower_than,
        beta_more_than=beta_more_than,
        beta_lower_than=beta_lower_than,
        dividend_more_than=dividend_more_than,
        dividend_lower_than=dividend_lower_than,
        sector=sector,
        industry=industry,
        exchange=exchange,
        country=country,
        is_etf=is_etf,
        is_fund=is_fund,
        is_actively_trading=is_actively_trading,
        limit=limit,
    )
    return content, _output("screen_stocks", artifact)


@tool(args_schema=OptionsChainArgs, response_format="content_and_artifact")
@names_fallbacks
async def get_options_chain(
    symbol: str,
    config: RunnableConfig,
    contract_type: Optional[Literal["call", "put"]] = None,
    expiration_date_gte: Optional[str] = None,
    expiration_date_lte: Optional[str] = None,
    strike_min: Optional[float] = None,
    strike_max: Optional[float] = None,
    limit: int = 20,
) -> Tuple[str, Dict[str, Any]]:
    """
    Options contracts for an underlying with each one's latest session price, IV,
    delta and open interest, filterable by type, expiration range, and strike.
    US-listed options only; not for non-US underlyings.

    Args:
        symbol: Underlying ticker (e.g. "AAPL", "TSLA").
        contract_type: "call" or "put" (default: both).
        expiration_date_gte: Min expiration "YYYY-MM-DD".
        expiration_date_lte: Max expiration "YYYY-MM-DD".
        strike_min: Min strike filter.
        strike_max: Max strike filter.
        limit: Max contracts (default 20, max 1000).
    """
    content, artifact = await fetch_options_chain(
        symbol, contract_type, expiration_date_gte, expiration_date_lte,
        strike_min, strike_max, limit, config=config,
    )
    return content, _output("get_options_chain", artifact)


@tool(response_format="content_and_artifact")
async def get_market_movers(
    config: RunnableConfig,
    direction: str = "gainers",
) -> Tuple[str, Dict[str, Any]]:
    """
    Top US market movers — the biggest daily gainers or losers among tickers with
    significant volume. US market only.

    Args:
        direction: "gainers" or "losers" (default "gainers").
    """
    content, artifact = await fetch_market_movers(direction, config=config)
    return content, _output("get_market_movers", artifact)
