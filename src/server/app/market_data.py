"""
FastAPI router for market data proxy endpoints.

Provides cached access to FMP intraday data for stocks and indexes.
"""

import logging
import re
import time
from datetime import date, timedelta
from typing import NamedTuple, Optional

from fastapi import APIRouter, HTTPException, Query

from src.server.dependencies.principal import DataReadUserId
from src.server.utils.api import upstream_failure
from src.utils.refusals import refused

from src.server.models.market_data import (
    IntradayDataPoint,
    IntradayResponse,
    DailyResponse,
    BatchIntradayRequest,
    BatchIntradayResponse,
    CacheMetadata,
    BatchCacheStats,
    CompanyOverviewResponse,
    CompanyProfile,
    CompanyProfilesRequest,
    CompanyProfilesResponse,
    StockSearchResult,
    StockSearchResponse,
    PriceTargetSummary,
    AnalystGrade,
    AnalystDataResponse,
    SnapshotData,
    SnapshotResponse,
    MarketStatusResponse,
    STOCK_INTERVALS,
    INDEX_INTERVALS,
)
from src.server.app.bars import resolve_instrument
from src.server.services.cache.intraday_cache_service import (
    IntradayCacheService,
)
from src.server.services.cache.daily_cache_service import (
    DailyCacheService,
)
from src.data_client.normalize import listing_currency, series_lineage
from src.server.services.cache._ohlcv_envelope import series_publisher
from src.server.services.cache.quote_cache_service import QuoteCacheService
from src.server.services.cache.profile_cache_service import get_profiles
from src.data_client.freshness import measure_daily, measure_quote
from src.packs.finance.chart_freshness import measure_chart
from src.packs.finance.market_hours import us_market_status
from market_protocol import (
    InstrumentRef, display_spelling, is_family_index, served_display_decimals, to_canonical, to_legacy_api,
)
from market_protocol.enums import AssetClass

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/api/v1/market-data",
    tags=["market-data"],
)


_DAY_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_EARLIEST_DAY = date(1900, 1, 1)
# Longest spelling a symbol takes (BTC-USD.CRYPTO, 600519.XSHG); a longer one
# is refused before it keys a cache entry or reaches a provider.
_MAX_SYMBOL_LENGTH = 32
_MAX_SEARCH_EXCHANGES = 20


def _window(from_date: Optional[str], to_date: Optional[str]) -> None:
    """Refuse a ``from``/``to`` that is not a ``YYYY-MM-DD`` day in a plausible
    range, or a range that ends before it starts.

    A past window keys its own cache entry by these strings, so free text would
    make every request a miss and a fresh upstream fetch.
    """
    days = []
    for name, value in (("from", from_date), ("to", to_date)):
        if value is None:
            days.append(None)
            continue
        try:
            if not _DAY_RE.match(value):
                raise ValueError
            day = date.fromisoformat(value)
        except ValueError:
            raise HTTPException(status_code=422, detail=f"{name} must be YYYY-MM-DD") from None
        if not _EARLIEST_DAY <= day <= date.today() + timedelta(days=366):
            raise HTTPException(status_code=422, detail=f"{name} is out of range")
        days.append(day)
    if days[0] and days[1] and days[0] > days[1]:
        raise HTTPException(status_code=422, detail="from is after to")


def _check_symbol_length(
    symbol: str, *, route: str = "/api/v1/market-data", user_id: Optional[str] = None
) -> None:
    if len(symbol) > _MAX_SYMBOL_LENGTH:
        refused(
            logger, "market_data.symbol_length",
            "%s refused a symbol of %d characters for user %s: the cap is %d",
            route, len(symbol), user_id, _MAX_SYMBOL_LENGTH, key=user_id,
        )
        raise HTTPException(status_code=422, detail="Symbol is too long")


def _convert_data_points(raw_data: list) -> list[IntradayDataPoint]:
    """Convert raw OHLCV data to IntradayDataPoint models."""
    return [
        IntradayDataPoint(
            time=point.get("time", 0),
            open=point.get("open", 0.0),
            high=point.get("high", 0.0),
            low=point.get("low", 0.0),
            close=point.get("close", 0.0),
            volume=point.get("volume"),
            volume_missing=point.get("volume") is None,
        )
        for point in raw_data
    ]


def _price_ref(symbol: str, *, is_index: bool = False, equity: bool = False):
    """Canonical ref for *symbol*, or None when the spelling is unparseable.

    The legacy REST models carry currency/timezone as optional fields, so an
    unresolvable symbol degrades to nulls rather than failing the request.
    """
    hint = AssetClass.INDEX if is_index else (AssetClass.EQUITY if equity else None)
    try:
        return to_canonical(symbol, asset_class=hint)
    except Exception:
        logger.debug("market_data.ref.unresolved | symbol=%r", symbol)
        return None


def _currency_of(symbol: str, *, is_index: bool = False, equity: bool = False) -> Optional[str]:
    return listing_currency(_price_ref(symbol, is_index=is_index, equity=equity))


class _SeriesMeta(NamedTuple):
    fields: dict  # currency / timezone / price_treatment on the response
    source: Optional[str]  # provider that filled the series
    tier: str  # declared tier, for a freshness measurement to defer to


def _series_meta(symbol: str, result, *, is_index: bool = False, equity: bool = False) -> _SeriesMeta:
    """What a legacy bars response says about its series, resolved once.

    Currency and timezone come from the InstrumentRef. Lineage comes from the
    cached v4 envelope header the way :mod:`src.server.app.bars` reads it,
    falling back to the publisher's declared lineage. The header's
    ``publisher`` is recorded at fetch time and carried through the cache, so
    a hit credits the same provider a cold fetch would.
    """
    ref = _price_ref(symbol, is_index=is_index, equity=equity)
    header = result.header or {}
    treatment, tier = series_lineage(series_publisher(header), ref)
    return _SeriesMeta(
        fields={
            "currency": listing_currency(ref),
            "display_decimals": served_display_decimals(ref) if ref else None,
            "timezone": ref.tz if ref else None,
            "price_treatment": header.get("price_treatment") or treatment,
        },
        source=series_publisher(header) or None,
        tier=str(header.get("tier") or tier.value),
    )


def _cache_meta(result) -> CacheMetadata:
    return CacheMetadata(
        cached=result.cached,
        cache_key=result.cache_key,
        ttl_remaining=result.ttl_remaining,
        refreshed_in_background=result.background_refresh_triggered,
        watermark=result.watermark,
        complete=result.complete,
        market_phase=result.market_phase,
        truncated=result.truncated,
        revision=(result.header or {}).get("revision"),
    )


def _boundary_symbol(symbol: str, *, is_index: bool = False, equity: bool = False) -> str:
    """Protocol boundary: canonicalize an inbound spelling, then map back to
    the legacy API form.

    Every spelling of one instrument (``aapl`` / ``AAPL.US`` / ``^GSPC`` /
    ``I:SPX`` / ``SPX.INDEX``) collapses here so caches and providers see a
    single spelling. ``equity=True`` (stock OHLCV endpoints) suppresses the
    bare index-family auto-detect so a real equity ticker that collides with
    an index alias (COMP) is not silently served index data; explicit ``^``/
    ``I:`` spellings still resolve as indexes. Reverse-mapped to the legacy
    form until the Phase 3 instrument_key cache cutover. Unparseable input
    passes through untouched.
    """
    ref = _price_ref(symbol, is_index=is_index, equity=equity)
    if ref is None:
        return symbol
    return _legacy_spelling(ref, equity=equity)


def _listing_symbol(symbol: str) -> str:
    """:func:`_boundary_symbol` for the routes keyed on a listing (overview, analyst data).

    A listing's alias collapses as anywhere else (600519.SS → 600519.SH), but
    an FX pair keeps the caller's spelling: its legacy form EUR-USD resolves as
    an equity ticker once the company data reads it again. A refused spelling
    is a 422, since passed through it only fails at the upstream, as a 500.
    """
    ref = resolve_instrument(symbol, AssetClass.EQUITY)
    if ref.asset_class is AssetClass.FX:
        return symbol.upper()
    return _legacy_spelling(ref, equity=True)


def _series_symbol(symbol: str, *, is_index: bool) -> str:
    """:func:`_boundary_symbol` for a single-series OHLCV route, where a refused spelling is a 422.

    The series cache keys on the canonical instrument, so a spelling passed
    through untouched would only fail there, as a 500.
    """
    ref = resolve_instrument(symbol, AssetClass.INDEX if is_index else AssetClass.EQUITY)
    return _legacy_spelling(ref, equity=not is_index)


def _legacy_spelling(ref: InstrumentRef, *, equity: bool) -> str:
    legacy = to_legacy_api(ref)
    if equity and is_family_index(ref):
        # Explicit index spelling (^GSPC / I:SPX) on an equity endpoint: keep
        # the marker, or downstream re-canonicalization (cache keys, which
        # hint EQUITY) would flip it to an equity. Only the venue-less family
        # indexes need it; an exchange-listed index (000001.SH on XSHG)
        # carries its venue and must stay bare, or the caret reaches the
        # upstream verbatim and misses.
        return f"^{legacy}"
    return legacy


def _boundary_symbols(
    symbols: list[str], *, is_index: bool = False, equity: bool = False
) -> list[str]:
    """Boundary-map a symbol list, deduping spellings that collapse."""
    return list(
        dict.fromkeys(_boundary_symbol(s, is_index=is_index, equity=equity) for s in symbols)
    )


def _requested(symbol: str) -> str:
    """The caller's own spelling, echoed back on single-instrument responses.

    The boundary collapses aliases (``AAPL.US`` → ``AAPL``) for caches and
    providers, but a client keys its rows by what it asked for, so the response
    answers in that spelling. The one exception is the venue suffix, which is
    always ours: ``600519.SS`` answers as ``600519.SH``.
    """
    return display_spelling(symbol)


async def _get_daily(
    symbol: str, user_id: str, from_date, to_date, *, is_index: bool = False,
    echo: str | None = None,
) -> DailyResponse:
    service = DailyCacheService.get_instance()
    result = await service.get_stock_daily(
        symbol=symbol, from_date=from_date, to_date=to_date,
        is_index=is_index, user_id=user_id,
    )
    if result.error:
        logger.error("Error fetching daily data for %s: %s", symbol, result.error)
        raise upstream_failure("daily data")
    data_points = _convert_data_points(result.data)
    meta = _series_meta(symbol, result, is_index=is_index, equity=not is_index)
    return DailyResponse(
        symbol=echo or result.symbol, data=data_points, count=len(data_points),
        **meta.fields,
        freshness=measure_daily(symbol, result.data, is_index=is_index, source=meta.source),
        cache=_cache_meta(result),
    )


# =============================================================================
# OHLCV Endpoints
# =============================================================================


def _check_interval(interval: str, is_index: bool) -> None:
    allowed, kind = (INDEX_INTERVALS, "indexes") if is_index else (STOCK_INTERVALS, "stocks")
    if interval not in allowed:
        raise HTTPException(
            status_code=422,
            detail=f"Invalid interval '{interval}' for {kind}. Supported: {', '.join(allowed)}"
        )


async def _get_intraday(
    symbol: str, user_id: str, interval: str, from_date, to_date, *, is_index: bool,
) -> IntradayResponse:
    """One intraday series. A stock answers in the caller's spelling; an index
    in the cache's, as it always has."""
    _check_interval(interval, is_index)
    _window(from_date, to_date)
    _check_symbol_length(
        symbol,
        route=f"{router.prefix}/intraday/{'indexes' if is_index else 'stocks'}/{{symbol}}",
        user_id=user_id,
    )
    requested = _requested(symbol)
    symbol = _series_symbol(symbol, is_index=is_index)
    try:
        service = IntradayCacheService.get_instance()
        fetch = service.get_index_intraday if is_index else service.get_stock_intraday
        result = await fetch(
            symbol=symbol, interval=interval, from_date=from_date, to_date=to_date, user_id=user_id,
        )
        if result.error:
            logger.error("Error fetching intraday data for %s: %s", symbol, result.error)
            raise upstream_failure("intraday data")
        data_points = _convert_data_points(result.data)
        meta = _series_meta(symbol, result, is_index=is_index, equity=not is_index)
        return IntradayResponse(
            symbol=result.symbol if is_index else requested,
            interval=result.interval,
            data=data_points,
            count=len(data_points),
            **meta.fields,
            freshness=await measure_chart(
                symbol, result.interval, result.data, ref=_price_ref(symbol, is_index=is_index, equity=not is_index),
                is_index=is_index, tier=meta.tier, source=meta.source, user_id=user_id,
            ),
            cache=_cache_meta(result),
        )
    except HTTPException:
        raise
    except Exception as e:
        kind = "index" if is_index else "stock"
        logger.error(f"Error fetching {kind} intraday data for {symbol}: {e}")
        raise upstream_failure("intraday data")


async def _get_batch_intraday(
    request: BatchIntradayRequest, user_id: str, *, is_index: bool,
) -> BatchIntradayResponse:
    _check_interval(request.interval, is_index)
    _window(request.from_date, request.to_date)
    for symbol in request.symbols:
        _check_symbol_length(
            symbol,
            route=f"{router.prefix}/intraday/{'indexes' if is_index else 'stocks'}",
            user_id=user_id,
        )
    try:
        service = IntradayCacheService.get_instance()
        fetch = service.get_batch_indexes if is_index else service.get_batch_stocks
        results, errors, cache_stats = await fetch(
            symbols=_boundary_symbols(request.symbols, is_index=is_index, equity=not is_index),
            interval=request.interval,
            from_date=request.from_date,
            to_date=request.to_date,
            user_id=user_id,
        )
        return BatchIntradayResponse(
            interval=request.interval,
            results={symbol: _convert_data_points(data) for symbol, data in results.items()},
            # Each value is the upstream error's text (logged where it was
            # caught); the caller learns only which symbols failed.
            errors={symbol: "Failed to fetch intraday data" for symbol in errors},
            cache_stats=BatchCacheStats(**cache_stats),
        )
    except HTTPException:
        raise
    except Exception as e:
        kind = "index" if is_index else "stock"
        logger.error(f"Error fetching batch {kind} intraday data: {e}")
        raise upstream_failure("intraday data")


@router.get(
    "/intraday/stocks/{symbol}",
    response_model=IntradayResponse,
    summary="Get stock intraday data",
    description="Retrieve intraday OHLCV data for a single stock symbol.",
)
async def get_stock_intraday(
    symbol: str,
    user_id: DataReadUserId,
    interval: str = Query("1min", description="Data interval (1min, 5min, 15min, 30min, 1hour, 4hour)"),
    from_date: Optional[str] = Query(None, alias="from", description="Start date (YYYY-MM-DD)"),
    to_date: Optional[str] = Query(None, alias="to", description="End date (YYYY-MM-DD)"),
) -> IntradayResponse:
    """Get intraday data for a single stock."""
    return await _get_intraday(symbol, user_id, interval, from_date, to_date, is_index=False)


@router.get(
    "/intraday/indexes/{symbol}",
    response_model=IntradayResponse,
    summary="Get index intraday data",
    description="Retrieve intraday OHLCV data for a single index symbol.",
)
async def get_index_intraday(
    symbol: str,
    user_id: DataReadUserId,
    interval: str = Query("1min", description="Data interval (1min, 5min, 1hour)"),
    from_date: Optional[str] = Query(None, alias="from", description="Start date (YYYY-MM-DD)"),
    to_date: Optional[str] = Query(None, alias="to", description="End date (YYYY-MM-DD)"),
) -> IntradayResponse:
    """Get intraday data for a single index."""
    return await _get_intraday(symbol, user_id, interval, from_date, to_date, is_index=True)


@router.get(
    "/daily/stocks/{symbol}",
    response_model=DailyResponse,
    summary="Get stock daily historical data",
    description="Retrieve daily EOD OHLCV data for a single stock symbol (~500 days by default).",
)
async def get_stock_daily(
    symbol: str,
    user_id: DataReadUserId,
    from_date: Optional[str] = Query(None, alias="from", description="Start date (YYYY-MM-DD)"),
    to_date: Optional[str] = Query(None, alias="to", description="End date (YYYY-MM-DD)"),
) -> DailyResponse:
    """Get daily historical data for a single stock."""
    _window(from_date, to_date)
    _check_symbol_length(
        symbol, route=f"{router.prefix}/daily/stocks/{{symbol}}", user_id=user_id
    )
    try:
        return await _get_daily(
            _series_symbol(symbol, is_index=False), user_id, from_date, to_date,
            echo=_requested(symbol),
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching daily stock data for {symbol}: {e}")
        raise upstream_failure("daily data")


@router.get(
    "/daily/indexes/{symbol}",
    response_model=DailyResponse,
    summary="Get index daily historical data",
    description="Retrieve daily EOD OHLCV data for a single index symbol (~500 days by default).",
)
async def get_index_daily(
    symbol: str,
    user_id: DataReadUserId,
    from_date: Optional[str] = Query(None, alias="from", description="Start date (YYYY-MM-DD)"),
    to_date: Optional[str] = Query(None, alias="to", description="End date (YYYY-MM-DD)"),
) -> DailyResponse:
    """Get daily historical data for a single index."""
    _window(from_date, to_date)
    _check_symbol_length(
        symbol, route=f"{router.prefix}/daily/indexes/{{symbol}}", user_id=user_id
    )
    try:
        return await _get_daily(
            _series_symbol(symbol, is_index=True), user_id, from_date, to_date, is_index=True,
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching daily index data for {symbol}: {e}")
        raise upstream_failure("daily data")


@router.post(
    "/intraday/stocks",
    response_model=BatchIntradayResponse,
    summary="Get batch stock intraday data",
    description="Retrieve intraday OHLCV data for multiple stock symbols (max 50).",
)
async def get_batch_stocks_intraday(
    request: BatchIntradayRequest,
    user_id: DataReadUserId,
) -> BatchIntradayResponse:
    """Get intraday data for multiple stocks."""
    return await _get_batch_intraday(request, user_id, is_index=False)


@router.post(
    "/intraday/indexes",
    response_model=BatchIntradayResponse,
    summary="Get batch index intraday data",
    description="Retrieve intraday OHLCV data for multiple index symbols (max 50).",
)
async def get_batch_indexes_intraday(
    request: BatchIntradayRequest,
    user_id: DataReadUserId,
) -> BatchIntradayResponse:
    """Get intraday data for multiple indexes."""
    return await _get_batch_intraday(request, user_id, is_index=True)


# =============================================================================
# Stock Search Endpoint
# =============================================================================


@router.get(
    "/search/stocks",
    response_model=StockSearchResponse,
    summary="Search stocks by keyword",
    description="Search for stocks by symbol or company name using keywords.",
)
async def search_stocks(
    user_id: DataReadUserId,
    query: str = Query(
        ..., description="Search query (symbol or company name)", min_length=1, max_length=100,
    ),
    limit: int = Query(50, description="Maximum number of results to return", ge=1, le=100),
    exchange: list[str] = Query(default=[], description="Filter by exchange short names (e.g., NASDAQ, NYSE)"),
) -> StockSearchResponse:
    """
    Search for stocks by keyword.
    
    Searches both ticker symbols and company names. Returns matching stocks
    with their symbols, names, and exchange information, the closest matches
    first and the most traded first among equally close ones
    (:mod:`src.server.services.symbol_search`).
    
    Example queries:
    - "AAPL" - Find by symbol
    - "Apple" - Find by company name
    - "Micro" - Partial match
    """
    if not query or not query.strip():
        raise HTTPException(status_code=422, detail="Query parameter is required and cannot be empty")
    if len(exchange) > _MAX_SEARCH_EXCHANGES or any(len(e) > 16 for e in exchange):
        refused(
            logger, "market_data.search_exchange_cap",
            "%s/search/stocks refused %d exchange filters for user %s: "
            "the cap is %d filters of at most 16 characters",
            router.prefix, len(exchange), user_id, _MAX_SEARCH_EXCHANGES, key=user_id,
        )
        raise HTTPException(status_code=422, detail="Too many or too long exchange filters")

    try:
        from src.server.services.symbol_search import NoSearchSource, search_symbols

        try:
            rows = await search_symbols(query, limit, user_id, frozenset(e.upper() for e in exchange))
        except NoSearchSource:
            raise HTTPException(status_code=503, detail="No financial data provider available")

        # Cut before validating: the rows past the limit are never shown, and
        # a provider row with a null name would otherwise fail the request.
        results = [
            StockSearchResult(
                symbol=item.get("symbol", ""),
                name=item.get("name") or "",
                nameLocal=item.get("nameLocal"),
                nameEn=item.get("nameEn"),
                currency=item.get("currency"),
                stockExchange=item.get("stockExchange"),
                exchangeShortName=item.get("exchangeShortName"),
                match=item.get("match"),
            )
            for item in rows[:limit]
        ]

        return StockSearchResponse(query=query.strip(), results=results, count=len(results))

    except HTTPException:
        raise
    except Exception as e:
        # The query is user content and an upstream error's text carries the
        # request URL, so neither reaches the log or the response.
        logger.error("Error searching stocks: %s", type(e).__name__)
        raise HTTPException(status_code=500, detail="Failed to search stocks")


# =============================================================================
# Company Overview Endpoint
# =============================================================================


@router.get(
    "/stocks/{symbol}/overview",
    response_model=CompanyOverviewResponse,
    summary="Get company overview",
    description="Retrieve comprehensive company overview data including quote, performance, analyst ratings, financials, and revenue breakdown.",
)
async def get_company_overview(symbol: str, user_id: DataReadUserId) -> CompanyOverviewResponse:
    """Get company overview data for a stock symbol."""
    if not symbol or not symbol.strip():
        raise HTTPException(status_code=422, detail="Symbol is required")

    # Same boundary as the OHLCV and snapshot routes: an alias spelling
    # (600519.SS) must reach the cache and the upstream as the one spelling
    # they know, or the quote half of the overview comes back empty.
    symbol_upper = _listing_symbol(symbol.strip())
    try:
        from src.utils.cache.redis_cache import get_cache_client

        cache = get_cache_client()
        cache_key = f"overview:{symbol_upper}"

        cached = await cache.get(cache_key)
        if cached is not None:
            # Keyed on the instrument, so the hit may be another spelling's.
            return CompanyOverviewResponse(**{
                **cached,
                "symbol": _requested(symbol),
                "quote": _remeasured(cached.get("quote"), symbol_upper),
            })

        from src.tools.market_data.company import fetch_company_overview_data

        artifact = await fetch_company_overview_data(symbol_upper)

        response = CompanyOverviewResponse(
            symbol=_requested(symbol),
            name=artifact.get("name"),
            nameEn=artifact.get("nameEn"),
            currency=artifact.get("currency") or _currency_of(symbol_upper, equity=True),
            reportedCurrency=artifact.get("reportedCurrency"),
            assetClass=artifact.get("assetClass"),
            asOfTs=int(time.time() * 1000),
            quote=artifact.get("quote"),
            performance=artifact.get("performance"),
            analystRatings=artifact.get("analystRatings"),
            quarterlyFundamentals=artifact.get("quarterlyFundamentals"),
            earningsSurprises=artifact.get("earningsSurprises"),
            cashFlow=artifact.get("cashFlow"),
            revenueByProduct=artifact.get("revenueByProduct"),
            revenueByGeo=artifact.get("revenueByGeo"),
        )
        await cache.set(cache_key, response.model_dump(), ttl=300)
        return response

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching company overview for {symbol}: {e}")
        raise upstream_failure("company overview")


# =============================================================================
# Company Profiles Endpoint
# =============================================================================

@router.post(
    "/profiles",
    response_model=CompanyProfilesResponse,
    summary="Get company profiles",
    description="Name, sector, industry, market cap, currency, exchange and country for up to 50 stocks.",
)
async def get_company_profiles(
    request: CompanyProfilesRequest,
    user_id: DataReadUserId,
) -> CompanyProfilesResponse:
    """Profiles for many listings, each cached on its own instrument."""
    errors: dict[str, str] = {}
    # Keyed by the spelling as sent, so a caller finds each answer under what it
    # asked for (600519.SS, which answers as 600519.SH); two spellings of one
    # listing share a read.
    listings: dict[str, str] = {}
    for raw in dict.fromkeys(s.strip().upper() for s in request.symbols if s and s.strip()):
        try:
            listings[raw] = _listing_symbol(raw)
        except HTTPException as e:
            errors[raw] = str(e.detail)

    profiles = await get_profiles(list(dict.fromkeys(listings.values())))
    results: dict[str, CompanyProfile] = {}
    for requested, listing in listings.items():
        if listing in profiles.failed:
            errors[requested] = profiles.failed[listing]
        elif profiles.found.get(listing):
            results[requested] = CompanyProfile(symbol=_requested(requested), **profiles.found[listing])
    return CompanyProfilesResponse(results=results, errors=errors)


# =============================================================================
# Analyst Data Endpoint
# =============================================================================


def _remeasured(quote: Optional[dict], symbol: str) -> Optional[dict]:
    """A cached overview quote with its freshness measured now.

    The overview caches for minutes, and a label measured at write time would
    keep calling an aging print live; the print time, tier and source it was
    measured from ride the cached row.
    """
    fresh = (quote or {}).get("freshness")
    if not isinstance(fresh, dict):
        return quote
    return {**quote, "freshness": measure_quote(
        symbol, fresh.get("actual_latest"), quote.get("tier"),
        regular_only=bool(quote.get("regular_only")), source=fresh.get("source"),
    ).model_dump(mode="json")}


# The most grades one answer holds, and what every cached entry is fetched with.
_MAX_GRADES = 200


def _may_answer_later(raw: object) -> bool:
    """Whether a fetch failed in a way that may pass: a vendor's 4xx, such as
    a symbol the key's plan leaves out, comes back the same every time."""
    status = getattr(raw, "status_code", None)
    return isinstance(raw, BaseException) and (status is None or status in (408, 429) or status >= 500)


@router.get(
    "/stocks/{symbol}/analyst-data",
    response_model=AnalystDataResponse,
    summary="Get analyst price targets and grades",
    description="Retrieve analyst price target consensus and recent stock grade changes.",
)
async def get_analyst_data(
    symbol: str,
    user_id: DataReadUserId,
    grade_limit: int = Query(50, description="Maximum number of grade records to return", ge=1, le=_MAX_GRADES),
) -> AnalystDataResponse:
    """Get analyst data for a stock symbol."""
    if not symbol or not symbol.strip():
        raise HTTPException(status_code=422, detail="Symbol is required")

    # Keyed and fetched on the instrument, answered in the caller's spelling.
    symbol_upper = _listing_symbol(symbol.strip())

    try:
        import asyncio
        from src.utils.cache.redis_cache import get_cache_client
        from src.data_client import get_financial_data_provider
        from src.data_client.fmp import get_fmp_client

        def answer(full: AnalystDataResponse) -> AnalystDataResponse:
            return full.model_copy(
                update={"symbol": _requested(symbol), "grades": full.grades[:grade_limit]}
            )

        cache = get_cache_client()
        cache_key = f"analyst:all:{symbol_upper}"

        cached = await cache.get(cache_key)
        if cached is not None:
            return answer(AnalystDataResponse(**cached))

        provider = await get_financial_data_provider()
        if provider.financial is None:
            raise HTTPException(status_code=503, detail="No financial data provider available")

        # Price targets: via provider (works for FMP and yfinance)
        # Grades: FMP-only (per-analyst records); gracefully empty otherwise
        async def _fetch_grades() -> list:
            try:
                fmp_client = await get_fmp_client()
            except ValueError:  # no FMP key: this deployment has no grades
                return []
            return await fmp_client.get_stock_grades(symbol_upper, limit=_MAX_GRADES)

        price_targets_raw, grades_raw = await asyncio.gather(
            provider.financial.get_analyst_price_targets(symbol_upper),
            _fetch_grades(),
            return_exceptions=True,
        )

        price_targets = None
        if isinstance(price_targets_raw, list) and len(price_targets_raw) > 0:
            pt = price_targets_raw[0]
            price_targets = PriceTargetSummary(
                targetHigh=pt.get("targetHigh"),
                targetLow=pt.get("targetLow"),
                targetConsensus=pt.get("targetConsensus"),
                targetMedian=pt.get("targetMedian"),
            )
        elif isinstance(price_targets_raw, Exception):
            logger.warning(f"Failed to fetch price targets for {symbol_upper}: {price_targets_raw}")

        grades = []
        if isinstance(grades_raw, list):
            for g in grades_raw[:_MAX_GRADES]:  # FMP may send every grade it has
                grades.append(AnalystGrade(
                    date=g.get("date", ""),
                    company=g.get("gradingCompany", ""),
                    previousGrade=g.get("previousGrade"),
                    newGrade=g.get("newGrade"),
                    action=g.get("action"),
                ))
        elif isinstance(grades_raw, Exception):
            logger.warning("Failed to fetch grades for %s: %s", symbol_upper, grades_raw)

        response = AnalystDataResponse(
            symbol=_requested(symbol),
            priceTargets=price_targets,
            grades=grades,
        )
        # Every user reads this entry, so an answer an outage left short is kept
        # only long enough to spare a provider that is down. No answer at all is
        # one too: yfinance returns an empty result for a request that failed.
        raws = (price_targets_raw, grades_raw)
        short = any(_may_answer_later(raw) for raw in raws) or not any(raws)
        await cache.set(cache_key, response.model_dump(), ttl=60 if short else 900)
        return answer(response)

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching analyst data for {symbol}: {e}")
        raise upstream_failure("analyst data")


# =============================================================================
# Snapshot Endpoints
# =============================================================================

_MARKET_STATUS_CACHE_TTL = 30  # seconds
_MARKET_STATUS_MARKETS = {"us", "cn", "hk"}

# Enforced batch width — matches the documented "max 250" in the query docs;
# bounds the Redis MGET width and upstream fan-out per request.
_MAX_BATCH_SNAPSHOT_SYMBOLS = 250
# Room for the full batch of the longest spellings, with separators.
_MAX_SNAPSHOT_QUERY_LENGTH = _MAX_BATCH_SNAPSHOT_SYMBOLS * (_MAX_SYMBOL_LENGTH + 1)


@router.get(
    "/snapshots/stocks",
    response_model=SnapshotResponse,
    summary="Get batch stock snapshots",
    description="Retrieve real-time snapshot data for multiple stock symbols.",
)
async def get_stock_snapshots(
    user_id: DataReadUserId,
    symbols: str = Query(
        ..., max_length=_MAX_SNAPSHOT_QUERY_LENGTH,
        description="Comma-separated stock symbols (max 250)",
    ),
) -> SnapshotResponse:
    """Get batch snapshots for stocks."""
    return await _get_batch_snapshots(symbols, "stocks", user_id)


@router.get(
    "/snapshots/indexes",
    response_model=SnapshotResponse,
    summary="Get batch index snapshots",
    description="Retrieve real-time snapshot data for multiple index symbols.",
)
async def get_index_snapshots(
    user_id: DataReadUserId,
    symbols: str = Query(
        ..., max_length=_MAX_SNAPSHOT_QUERY_LENGTH,
        description="Comma-separated index symbols (e.g. GSPC,IXIC,DJI)",
    ),
) -> SnapshotResponse:
    """Get batch snapshots for indexes."""
    return await _get_batch_snapshots(symbols, "indices", user_id)


def _snapshot(
    ref: InstrumentRef, row: dict, *, symbol: str,
    requested: Optional[list[str]] = None,
) -> SnapshotData:
    """A cached quote row, stated about the instrument it was cached under.

    Asset class comes from *ref*, never from the vendor's echo, which spells
    ``^GSPC`` as ``GSPC`` and would read as an equity. Currency is the vendor's
    when it states one, since it knows the counter it quoted (an RMB counter
    on a Hong Kong listing, a London price in pence), and the listing's
    otherwise. Freshness is measured at response time, never in the cache: a
    row's label would otherwise freeze at write time and keep claiming to be
    fresh.
    """
    return SnapshotData(**{
        **row,
        "currency": row.get("currency") or listing_currency(ref),
        "asset_class": ref.asset_class.value,
        "symbol": symbol,
        "requested": requested,
        "freshness": measure_quote(
            to_legacy_api(ref), row.get("as_of"), row.get("tier"),
            is_index=ref.asset_class is AssetClass.INDEX,
            regular_only=bool(row.get("regular_only")), source=row.get("source"),
        ),
    })


async def _get_batch_snapshots(
    symbols: str, asset_type: str, user_id: str,
) -> SnapshotResponse:
    """Shared implementation for batch stock/index snapshot endpoints.

    Thin wrapper over QuoteCacheService: per-instrument cache keys, one
    batched upstream fill for misses, in-flight dedup. Unresolvable symbols
    are dropped from the response (no null-field rows).
    """
    is_index = asset_type == "indices"
    # Every requested spelling of a collapsed instrument is answered: a client
    # keyed on its input (``AAPL`` in one widget, ``AAPL.US`` in another) must
    # find both, while the upstream fetch happens once.
    instruments: dict[str, tuple[InstrumentRef, list[str]]] = {}
    for spelling in (s.strip().upper() for s in symbols.split(",") if s.strip()):
        ref = _price_ref(spelling, is_index=is_index, equity=not is_index)
        if ref is None:
            continue
        spellings = instruments.setdefault(ref.instrument_key, (ref, []))[1]
        if spelling not in spellings:
            spellings.append(spelling)
    if not instruments:
        raise HTTPException(status_code=422, detail="At least one symbol is required")
    if len(instruments) > _MAX_BATCH_SNAPSHOT_SYMBOLS:
        raise HTTPException(
            status_code=422,
            detail=f"Too many symbols ({len(instruments)}); max {_MAX_BATCH_SNAPSHOT_SYMBOLS} per request",
        )

    try:
        quotes = await QuoteCacheService.get_instance().get_quotes(
            [ref for ref, _ in instruments.values()], user_id=user_id,
            daily_fallback=not is_index,
        )
        snapshots = []
        for ref, row in quotes:
            # One row per display spelling. ``600519.SS`` and ``600519.SH`` are
            # one row spelled ``.SH``, and ``requested`` names the caller's own
            # spellings it answers so a client keyed on its input still finds it.
            # An index answers in its legacy spelling, as it always has.
            shown: dict[str, list[str]] = {}
            for spelling in instruments[ref.instrument_key][1]:
                label = to_legacy_api(ref) if is_index else _requested(spelling)
                shown.setdefault(label, []).append(spelling)
            snapshots.extend(
                _snapshot(ref, row, symbol=symbol, requested=answers)
                for symbol, answers in shown.items()
            )
        return SnapshotResponse(snapshots=snapshots, count=len(snapshots))

    except HTTPException:
        raise
    except Exception as e:
        logger.error("Error fetching %s snapshots: %s", asset_type, e)
        raise upstream_failure("snapshots")


@router.get(
    "/snapshots/stocks/{symbol}",
    response_model=SnapshotData,
    summary="Get single stock snapshot",
    description="Retrieve real-time snapshot data for a single stock symbol.",
)
async def get_single_stock_snapshot(symbol: str, user_id: DataReadUserId) -> SnapshotData:
    """Get snapshot for a single stock — same cache path as the batch endpoint."""
    requested = _requested(symbol)
    ref = _price_ref(requested, equity=True)

    try:
        service = QuoteCacheService.get_instance()
        quotes = await service.get_quotes([ref], user_id=user_id, daily_fallback=True) if ref else []
        if not quotes:
            raise HTTPException(status_code=404, detail="No snapshot data available for this symbol")
        return _snapshot(ref, quotes[0][1], symbol=requested)

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching snapshot for {requested}: {e}")
        raise upstream_failure("snapshot")


# =============================================================================
# Market Status Endpoint
# =============================================================================


@router.get(
    "/status",
    response_model=MarketStatusResponse,
    summary="Get current market status (alias)",
    description="Alias for /market-status for backward compatibility.",
)
async def get_market_status_alias(
    user_id: DataReadUserId,
    market: str = Query("us", description="Market region: us, cn or hk"),
) -> MarketStatusResponse:
    """Alias for get_market_status."""
    return await get_market_status(user_id, market)


def _with_overnight(response: MarketStatusResponse, market: str) -> MarketStatusResponse:
    """*response* with the US overnight flag read off the calendar, as bars'
    ``market_phase`` is, whatever the provider said or left out. Applied on
    read, so a cached status turns at 21:00 with the phase."""
    if market != "us":
        return response
    return response.model_copy(update={"overnight": us_market_status()["overnight"]})


@router.get(
    "/market-status",
    response_model=MarketStatusResponse,
    summary="Get current market status",
    description="Retrieve the current market status (open, closed, extended hours).",
)
async def get_market_status(
    user_id: DataReadUserId,
    market: str = Query("us", description="Market region: us, cn or hk"),
) -> MarketStatusResponse:
    """Get current market status for *market*."""
    market = (market or "us").strip().lower()
    if market not in _MARKET_STATUS_MARKETS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported market '{market}'. Expected one of: "
            + ", ".join(sorted(_MARKET_STATUS_MARKETS)),
        )
    try:
        from src.utils.cache.redis_cache import get_cache_client
        from src.data_client import get_market_data_provider

        cache = get_cache_client()
        # Scoped per market — one clock per exchange region, never shared.
        cache_key = f"market:status:{market}"

        cached = await cache.get(cache_key)
        if cached is not None:
            return _with_overnight(MarketStatusResponse(**cached), market)

        provider = await get_market_data_provider()
        raw = await provider.get_market_status(user_id=user_id, market=market)

        response = MarketStatusResponse(
            market=raw.get("market"),
            afterHours=raw.get("afterHours"),
            earlyHours=raw.get("earlyHours"),
            overnight=raw.get("overnight"),
            serverTime=raw.get("serverTime"),
            exchanges=raw.get("exchanges"),
            providers=provider.source_names_for_market(market),
        )
        await cache.set(cache_key, response.model_dump(), ttl=_MARKET_STATUS_CACHE_TTL)

        return _with_overnight(response, market)

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching market status: {e}")
        raise upstream_failure("market status")
