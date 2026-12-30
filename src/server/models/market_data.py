"""
Pydantic models for market data endpoints.

This module provides request and response models for FMP intraday data proxy endpoints.
"""

from typing import Annotated, Any, Dict, List, Literal, Optional
from pydantic import BaseModel, ConfigDict, Field, field_validator

# Measured alongside the data it describes, so the model lives with the
# measurement in the data layer and is re-exported here for the REST models.
from src.data_client.freshness import Freshness


# Supported intervals for intraday data. 1s was removed from the REST API —
# second-level data exists only as the WS forming-bar stream (ohlcv-1s records).
SUPPORTED_INTERVALS = ("1min", "5min", "15min", "30min", "1hour", "4hour")
STOCK_INTERVALS = SUPPORTED_INTERVALS
INDEX_INTERVALS = SUPPORTED_INTERVALS


class IntradayDataPoint(BaseModel):
    """Single OHLCV data point for intraday chart data."""
    time: int = Field(..., description="Timestamp in Unix milliseconds")
    open: float = Field(..., description="Opening price")
    high: float = Field(..., description="High price")
    low: float = Field(..., description="Low price")
    close: float = Field(..., description="Closing price")
    volume: int = Field(..., description="Trading volume")
    volume_missing: bool = Field(
        default=False, exclude_if=lambda missing: not missing,
        description="True when volume is a legacy zero placeholder for unavailable data",
    )

    @field_validator("volume", mode="before")
    @classmethod
    def coerce_volume_to_int(cls, v: object) -> int:
        # The protocol treats a null volume as legitimate (index bars, and
        # Tushare rows with no `vol`), but the legacy wire is a plain int.
        if v is None:
            return 0
        if isinstance(v, float):
            return int(v)
        return v


class CacheMetadata(BaseModel):
    """Cache metadata for responses."""
    cached: bool = Field(..., description="Whether data was served from cache")
    cache_key: Optional[str] = Field(None, description="Cache key used")
    ttl_remaining: Optional[int] = Field(None, description="Remaining TTL in seconds")
    refreshed_in_background: bool = Field(False, description="Whether a background refresh was triggered")
    watermark: Optional[int] = Field(None, description="Timestamp of last returned bar (Unix ms)")
    complete: Optional[bool] = Field(None, description="True when all bars are immutable (market closed / historical)")
    market_phase: Optional[str] = Field(None, description="Current market phase: overnight, pre, open, post, or closed")
    truncated: Optional[bool] = Field(None, description="True when upstream fetch hit its bar limit")
    revision: Optional[int] = Field(
        None, description="Series revision; a new one means history was rebuilt (reload, don't merge)"
    )


class IntradayResponse(BaseModel):
    """Response for single symbol intraday data request."""

    model_config = ConfigDict(json_schema_extra={
        "example": {
            "symbol": "AAPL",
            "interval": "1min",
            "data": [
                {
                    "time": 1705322400000,
                    "open": 185.50,
                    "high": 185.75,
                    "low": 185.25,
                    "close": 185.60,
                    "volume": 1500000
                }
            ],
            "count": 1,
            "cache": {
                "cached": True,
                "cache_key": "ohlcv:AAPL.XNAS:ohlcv-1m",
                "ttl_remaining": 45,
                "refreshed_in_background": False
            }
        }
    })

    symbol: str = Field(..., description="Stock/index symbol")
    interval: str = Field(..., description="Data interval (e.g., 1min, 5min, 1hour)")
    data: List[IntradayDataPoint] = Field(default_factory=list, description="Intraday OHLCV data points")
    count: int = Field(0, description="Number of data points returned")
    currency: Optional[str] = Field(None, description="ISO 4217 code the prices are quoted in (e.g. USD, CNY)")
    display_decimals: Optional[int] = Field(None, description="Decimal places for the served prices")
    timezone: Optional[str] = Field(None, description="IANA timezone of the listing exchange (e.g. Asia/Shanghai)")
    price_treatment: Optional[str] = Field(None, description="Adjustment applied to the prices: raw, split_adjusted or dividend_adjusted")
    freshness: Optional[Freshness] = Field(None, description="Measured freshness of the served series")
    cache: CacheMetadata = Field(..., description="Cache metadata")


class DailyResponse(BaseModel):
    """Response for single symbol daily historical data request."""

    model_config = ConfigDict(json_schema_extra={
        "example": {
            "symbol": "AAPL",
            "data": [
                {
                    "time": 1705276800000,
                    "open": 185.50,
                    "high": 187.00,
                    "low": 184.25,
                    "close": 186.60,
                    "volume": 55000000
                }
            ],
            "count": 1,
            "cache": {
                "cached": True,
                "cache_key": "ohlcv:AAPL.XNAS:ohlcv-1d",
                "ttl_remaining": 3200,
                "refreshed_in_background": False
            }
        }
    })

    symbol: str = Field(..., description="Stock symbol")
    data: List[IntradayDataPoint] = Field(default_factory=list, description="Daily OHLCV data points")
    count: int = Field(0, description="Number of data points returned")
    currency: Optional[str] = Field(None, description="ISO 4217 code the prices are quoted in (e.g. USD, CNY)")
    display_decimals: Optional[int] = Field(None, description="Decimal places for the served prices")
    timezone: Optional[str] = Field(None, description="IANA timezone of the listing exchange (e.g. Asia/Shanghai)")
    price_treatment: Optional[str] = Field(None, description="Adjustment applied to the prices: raw, split_adjusted or dividend_adjusted")
    freshness: Optional[Freshness] = Field(None, description="Measured freshness of the served series")
    cache: CacheMetadata = Field(..., description="Cache metadata")


class BatchIntradayRequest(BaseModel):
    """Request for batch intraday data."""

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "example": {
                "symbols": ["AAPL", "MSFT", "GOOGL"],
                "interval": "15min",
                "from": "2024-01-01",
                "to": "2024-01-15"
            }
        },
    )

    symbols: List[str] = Field(
        ...,
        description="List of stock/index symbols (max 50)",
        min_length=1,
        max_length=50
    )
    interval: str = Field(
        "1min",
        description="Data interval (1min, 5min, 15min, 30min, 1hour, 4hour for stocks; 1min, 5min, 1hour for indexes)"
    )
    from_date: Optional[str] = Field(
        None,
        alias="from",
        description="Start date (YYYY-MM-DD format)"
    )
    to_date: Optional[str] = Field(
        None,
        alias="to",
        description="End date (YYYY-MM-DD format)"
    )


class BatchCacheStats(BaseModel):
    """Cache statistics for batch requests."""
    total_requests: int = Field(..., description="Total number of symbols requested")
    cache_hits: int = Field(0, description="Number of symbols served from cache")
    cache_misses: int = Field(0, description="Number of symbols fetched from API")
    background_refreshes: int = Field(0, description="Number of background refreshes triggered")


class BatchIntradayResponse(BaseModel):
    """Response for batch intraday data request."""

    model_config = ConfigDict(json_schema_extra={
        "example": {
            "interval": "15min",
            "results": {
                "AAPL": [
                    {
                        "time": 1705322400000,
                        "open": 185.50,
                        "high": 185.75,
                        "low": 185.25,
                        "close": 185.60,
                        "volume": 1500000
                    }
                ],
                "MSFT": [
                    {
                        "time": 1705322400000,
                        "open": 375.00,
                        "high": 375.50,
                        "low": 374.80,
                        "close": 375.25,
                        "volume": 800000
                    }
                ]
            },
            "errors": {
                "INVALID": "Symbol not found"
            },
            "cache_stats": {
                "total_requests": 3,
                "cache_hits": 2,
                "cache_misses": 1,
                "background_refreshes": 1
            }
        }
    })

    interval: str = Field(..., description="Data interval used for the request")
    results: Dict[str, List[IntradayDataPoint]] = Field(
        default_factory=dict,
        description="Map of symbol to intraday data points"
    )
    errors: Dict[str, str] = Field(
        default_factory=dict,
        description="Map of symbol to error message for failed requests"
    )
    cache_stats: BatchCacheStats = Field(..., description="Aggregated cache statistics")


class CompanyOverviewResponse(BaseModel):
    """Response for company overview endpoint."""
    symbol: str = Field(..., description="Stock ticker symbol")
    name: Optional[str] = Field(None, description="Company name")
    nameEn: Optional[str] = Field(None, description="English name when the primary name is local-market")
    currency: Optional[str] = Field(None, description="ISO 4217 code the prices are quoted in (e.g. USD, CNY)")
    reportedCurrency: Optional[str] = Field(
        None,
        description="ISO 4217 code the statement figures (fundamentals, earnings, cash flow, segments) are reported in; may differ from currency (0700.HK reports in CNY)",
    )
    assetClass: Optional[str] = Field(
        None, description="Set to 'index' for an index, which has a level but no company fundamentals"
    )
    asOfTs: Optional[int] = Field(
        None, description="When these figures were read from the providers, Unix ms; earlier than the response on a cache hit"
    )
    quote: Optional[Dict[str, Any]] = Field(None, description="Real-time quote data")
    performance: Optional[Dict[str, Any]] = Field(None, description="Price performance by period")
    analystRatings: Optional[Dict[str, Any]] = Field(None, description="Analyst rating distribution")
    quarterlyFundamentals: Optional[List[Dict[str, Any]]] = Field(None, description="Quarterly revenue/income data")
    earningsSurprises: Optional[List[Dict[str, Any]]] = Field(None, description="EPS actual vs estimate")
    cashFlow: Optional[List[Dict[str, Any]]] = Field(None, description="Quarterly cash flow data")
    revenueByProduct: Optional[Dict[str, Any]] = Field(None, description="Revenue breakdown by product")
    revenueByGeo: Optional[Dict[str, Any]] = Field(None, description="Revenue breakdown by geography")


class CompanyProfilesRequest(BaseModel):
    """Request for the company profiles of several listings."""
    # Each spelling is capped too: one the route refuses is echoed back in
    # ``errors``, keyed and worded with what was sent.
    symbols: List[Annotated[str, Field(max_length=32)]] = Field(
        ..., description="Stock symbols (max 50, each up to 32 characters)", min_length=1, max_length=50
    )


class CompanyProfile(BaseModel):
    """The slow-moving facts about a listing: what it is, not how it trades."""
    symbol: str = Field(..., description="Stock symbol, in the caller's spelling with our venue suffix (600519.SS answers as 600519.SH)")
    name: Optional[str] = Field(None, description="Company name, local-market name first")
    sector: Optional[str] = Field(None, description="Sector")
    industry: Optional[str] = Field(None, description="Industry")
    marketCap: Optional[float] = Field(None, description="Market capitalization, in the listing currency")
    currency: Optional[str] = Field(None, description="ISO 4217 code the listing trades in")
    exchange: Optional[str] = Field(None, description="Exchange short name (e.g. NASDAQ)")
    country: Optional[str] = Field(None, description="Country of the company")


class CompanyProfilesResponse(BaseModel):
    """Profiles keyed by the spelling as sent; a symbol with no profile is in neither map."""
    results: Dict[str, CompanyProfile] = Field(default_factory=dict, description="Profile by symbol")
    errors: Dict[str, str] = Field(default_factory=dict, description="Error message by symbol")


class PriceTargetSummary(BaseModel):
    """Price target summary from analyst consensus."""
    targetHigh: Optional[float] = Field(None, description="Highest price target")
    targetLow: Optional[float] = Field(None, description="Lowest price target")
    targetConsensus: Optional[float] = Field(None, description="Consensus (average) price target")
    targetMedian: Optional[float] = Field(None, description="Median price target")


class AnalystGrade(BaseModel):
    """Single analyst grade change record."""
    date: str = Field(..., description="Date of grade change (YYYY-MM-DD)")
    company: str = Field("", description="Grading company/institution name")
    previousGrade: Optional[str] = Field(None, description="Previous grade")
    newGrade: Optional[str] = Field(None, description="New grade")
    action: Optional[str] = Field(None, description="Action (upgrade, downgrade, maintained, etc.)")


class AnalystDataResponse(BaseModel):
    """Response for analyst data endpoint."""
    symbol: str = Field(..., description="Stock ticker symbol")
    priceTargets: Optional[PriceTargetSummary] = Field(None, description="Price target summary")
    grades: List[AnalystGrade] = Field(default_factory=list, description="Recent analyst grade changes")


class SnapshotData(BaseModel):
    """Normalized snapshot data for a single ticker."""
    symbol: str = Field(..., description="Ticker symbol")
    requested: Optional[List[str]] = Field(
        None,
        description="The request's own spellings this row answers (600519.SS asked, 600519.SH served)",
    )
    name: Optional[str] = Field(None, description="Ticker name")
    name_local: Optional[str] = Field(None, description="Local-market name (e.g. Chinese for CN/HK listings)")
    name_en: Optional[str] = Field(None, description="English name when the primary name is local-market")
    currency: Optional[str] = Field(None, description="ISO 4217 code the prices are quoted in (e.g. USD, CNY)")
    asset_class: Optional[str] = Field(
        None, description="equity / index / fund / crypto / fx; an index quotes a level in points, not a price"
    )
    price: Optional[float] = Field(None, description="Current / last price")
    change: Optional[float] = Field(None, description="Day change (absolute)")
    change_percent: Optional[float] = Field(None, description="Day change %")
    previous_close: Optional[float] = Field(None, description="Previous close price")
    open: Optional[float] = Field(None, description="Day open")
    high: Optional[float] = Field(None, description="Day high")
    low: Optional[float] = Field(None, description="Day low")
    volume: Optional[int] = Field(None, description="Day volume")
    market_status: Optional[str] = Field(
        None, description="Per-ticker market phase (e.g. open, early_trading, late_trading, overnight_trading, closed)",
    )
    last_minute_close: Optional[float] = Field(None, description="Latest minute-aggregate close (consolidated last sale; excludes odd-lot prints)")
    regular_close: Optional[float] = Field(None, description="Regular-session close (provider-exact, unlike the 1dp change fields)")
    regular_trading_change: Optional[float] = Field(None, description="Regular session change (close - prev close)")
    regular_trading_change_percent: Optional[float] = Field(None, description="Regular session change, in percent")
    early_trading_change: Optional[float] = Field(None, description="Pre-market change (absolute)")
    early_trading_change_percent: Optional[float] = Field(None, description="Pre-market change %")
    late_trading_change: Optional[float] = Field(None, description="After-hours change (absolute)")
    late_trading_change_percent: Optional[float] = Field(None, description="After-hours change %")
    overnight_trading_change: Optional[float] = Field(
        None, description="Overnight-session change from the last regular close (absolute); null when it has not traded overnight",
    )
    overnight_trading_change_percent: Optional[float] = Field(
        None, description="Overnight-session change % from the last regular close",
    )
    source: Optional[str] = Field(None, description="Provider that filled this row")
    tier: Optional[str] = Field(None, description="Quote freshness the provider declares: realtime / delayed_15m / eod")
    as_of: Optional[int] = Field(None, description="Time of the quoted print (Unix ms) when the provider reports one")
    last_trade_at: Optional[int] = Field(
        None, description="When the last trade printed (Unix ms), any session; null when the provider does not say",
    )
    regular_only: Optional[bool] = Field(
        None,
        description="True when the row quotes the regular session alone: no extended-hours prints, "
        "and it does not roll to the new trade date overnight",
    )
    freshness: Optional[Freshness] = Field(None, description="Measured freshness of this quote")


class SnapshotResponse(BaseModel):
    """Response for batch snapshot request."""
    snapshots: List[SnapshotData] = Field(default_factory=list, description="Snapshot data per symbol")
    count: int = Field(0, description="Number of snapshots returned")


class MarketStatusResponse(BaseModel):
    """Response for market status request."""
    market: Optional[str] = Field(None, description="Market status (open / closed / extended-hours)")
    afterHours: Optional[bool] = Field(None, description="Whether after-hours trading is active")
    earlyHours: Optional[bool] = Field(None, description="Whether pre-market trading is active")
    overnight: Optional[bool] = Field(
        None, description="Whether the overnight session is active (market reads extended-hours then)",
    )
    serverTime: Optional[str] = Field(None, description="Server time (ISO)")
    exchanges: Optional[Dict[str, Any]] = Field(None, description="Per-exchange status")
    providers: List[str] = Field(default_factory=list, description="Active market data provider names")


class StockSearchResult(BaseModel):
    """Single stock search result."""

    model_config = ConfigDict(json_schema_extra={
        "example": {
            "symbol": "AAPL",
            "name": "Apple Inc.",
            "currency": "USD",
            "stockExchange": "NASDAQ Global Select",
            "exchangeShortName": "NASDAQ"
        }
    })

    symbol: str = Field(..., description="Stock ticker symbol (e.g., AAPL)")
    name: str = Field(..., description="Company name")
    nameLocal: Optional[str] = Field(None, description="Local-market name (e.g. Chinese for CN/HK listings)")
    nameEn: Optional[str] = Field(None, description="English name when the primary name is local-market")
    currency: Optional[str] = Field(None, description="Currency code")
    stockExchange: Optional[str] = Field(None, description="Stock exchange name")
    exchangeShortName: Optional[str] = Field(None, description="Short exchange name")
    match: Optional[Literal["exact", "symbol_prefix", "name_word", "other"]] = Field(
        None,
        description="How directly the row answers the query: the symbol itself, a symbol starting "
        "with it, a name word starting with it, or neither (closest first)",
    )


class StockSearchResponse(BaseModel):
    """Response for stock search request."""

    model_config = ConfigDict(json_schema_extra={
        "example": {
            "query": "Apple",
            "results": [
                {
                    "symbol": "AAPL",
                    "name": "Apple Inc.",
                    "currency": "USD",
                    "stockExchange": "NASDAQ Global Select",
                    "exchangeShortName": "NASDAQ"
                }
            ],
            "count": 1
        }
    })

    query: str = Field(..., description="Search query used")
    results: List[StockSearchResult] = Field(default_factory=list, description="List of matching stocks")
    count: int = Field(0, description="Number of results returned")
