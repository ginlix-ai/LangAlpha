"""Daily EOD stock data caching with envelope metadata and incremental delta refresh.

Same envelope/delta pattern as IntradayCacheService, simplified for daily granularity:
- Single interval (1day) with its own TTL from config.
- Watermark is Unix ms (converted to an exchange-local date only for the
  delta-refresh ``from_date`` window).
- Market hours gating: no refresh when market is fully closed.

The delta-refresh / pinning / canonical-read core is shared with IntradayCacheService
via :class:`_SeriesCacheCore` (daily binds ``interval="1day"`` at every call
site); this module owns the daily specifics — the sync full-fetch path and its
single-flight serialization.
"""

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from src.config.settings import get_ohlcv_ttl
from src.data_client import get_market_data_provider
from src.data_client.instrument_clock import InstrumentClock, clock_for
from src.server.services.cache._ohlcv_envelope import (
    _is_stale_date,
    _needs_refresh,
    bars_in_window,
    is_watermark_stale,
    window_covers,
)
from src.server.services.cache._series_cache_core import (
    _SeriesCacheCore,
    is_live_window,
    spawn_bg_task,
)
from src.utils.cache.redis_cache import get_cache_client

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Cache key builder
# ---------------------------------------------------------------------------

class DailyCacheKeyBuilder:
    """Build cache keys for daily OHLCV data."""

    PREFIX = "ohlcv"

    @classmethod
    def _is_live(cls, to_date: Optional[str]) -> bool:
        return is_live_window(to_date)

    @classmethod
    def daily_key(
        cls,
        symbol: str,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        source: Optional[str] = None,
        is_index: bool = False,
    ) -> str:
        symbol = symbol.upper()
        src = f"{source}:" if source else ""
        market = "index" if is_index else "stock"
        if cls._is_live(to_date):
            return f"{cls.PREFIX}:{src}{market}:{symbol}:1day"
        return f"{cls.PREFIX}:{src}{market}:{symbol}:1day:{from_date}:{to_date}"


# ---------------------------------------------------------------------------
# Result dataclass
# ---------------------------------------------------------------------------

@dataclass
class DailyFetchResult:
    """Result of a daily data fetch operation."""

    symbol: str
    data: List[Dict[str, Any]]
    cached: bool
    ttl_remaining: Optional[int]
    background_refresh_triggered: bool
    cache_key: Optional[str] = None
    watermark: Optional[int] = None
    complete: Optional[bool] = None
    market_phase: Optional[str] = None
    truncated: Optional[bool] = None
    # v4 envelope header (lineage), carried from the fetch so the router builds
    # the wire Series header without a second cache read.
    header: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    end_trimmed: bool = False


# ---------------------------------------------------------------------------
# Service
# ---------------------------------------------------------------------------

class DailyCacheService(_SeriesCacheCore):
    """Singleton service for cached daily EOD stock data with delta refresh."""

    _instance: Optional["DailyCacheService"] = None
    _refresh_locks: Dict[str, asyncio.Lock]
    _logger = logger
    _log_delta = "Daily delta refresh"
    _log_discontinuity = "Daily discontinuity"
    _capability = "daily"

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._refresh_locks = {}
        return cls._instance

    @classmethod
    def get_instance(cls) -> "DailyCacheService":
        return cls()

    # -- helpers ----------------------------------------------------------

    @staticmethod
    def _base_ttl() -> int:
        return get_ohlcv_ttl("1day")

    # -- per-service hooks (genuine deltas) -------------------------------

    @staticmethod
    def _cache_client():
        return get_cache_client()

    @staticmethod
    async def _provider():
        return await get_market_data_provider()

    async def _fetch_chain(
        self, provider, symbol, interval, from_date, to_date, is_index, user_id,
    ) -> Tuple[List[Dict[str, Any]], Optional[str], bool]:
        return await provider.get_daily_with_source(
            symbol=symbol, from_date=from_date, to_date=to_date,
            is_index=is_index, user_id=user_id,
        )

    async def _fetch_from(
        self, provider, publisher, symbol, interval, from_date, to_date, is_index, user_id,
    ) -> Tuple[List[Dict[str, Any]], Optional[str], bool]:
        return await provider.get_daily_from(
            publisher, symbol, from_date=from_date, to_date=to_date,
            is_index=is_index, user_id=user_id,
        )

    # -- public API -------------------------------------------------------

    async def get_stock_daily(
        self,
        symbol: str,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        is_index: bool = False,
        user_id: Optional[str] = None,
        live: Optional[bool] = None,
    ) -> DailyFetchResult:
        normalized = symbol.lstrip("^").upper()

        base_ttl = self._base_ttl()
        clock = clock_for(normalized, is_index)
        phase = clock.market_phase()

        # --- Try cache (across all known sources) ---
        cache_key, envelope = await self._find_cached(normalized, "1day", from_date, to_date, is_index, live=live)
        is_live = DailyCacheKeyBuilder._is_live(to_date) if live is None else live
        if envelope is not None and is_live and not window_covers(envelope, from_date, clock):
            logger.info("Daily cache %s: cached window does not reach from=%s → fetch and extend", normalized, from_date)
            envelope = None

        if envelope is not None:
            bg_triggered = False
            # Historical daily envelopes skip live-only staleness checks but
            # still participate in truncated/soft-TTL refresh via is_live.
            if _needs_refresh(
                envelope, base_ttl, interval="1day", is_live=is_live,
                symbol=normalized, is_index=is_index, clock=clock,
            ):
                if is_live and (
                    _is_stale_date(envelope, clock=clock)
                    or is_watermark_stale(envelope, "1day", symbol=normalized, is_index=is_index, clock=clock)
                    or envelope.get("complete")
                ):
                    # Bars are behind the current trading date (stale date or a
                    # watermark that never advanced), a day-boundary transition,
                    # or a completed envelope past market reopen → sync re-fetch.
                    # Sync (not background) because the daily chart fetches this
                    # series once and never polls — a background refresh wouldn't
                    # reach the current request.
                    logger.info("Daily cache %s: stale/complete → sync re-fetch", normalized)
                    envelope = None
                elif is_live:
                    # Normal SWR: return stale bars, refresh in background.
                    bg_triggered = True
                    spawn_bg_task(
                        self._delta_refresh(cache_key, normalized, "1day", is_index=is_index, user_id=user_id)
                    )
                else:
                    # Historical window wants a retry (truncated / soft TTL) —
                    # re-fetch the bounded window synchronously. The unbounded
                    # delta refresh would fetch to the present and grow the
                    # windowed key past its requested range.
                    envelope = None

            if envelope is not None:
                return self._cached_result(
                    normalized, envelope, cache_key, phase,
                    from_date, to_date, clock,
                    background_refresh_triggered=bg_triggered,
                )

        # --- Cache miss / stale-discard: serialized full fetch ---
        return await self._full_fetch(
            normalized, from_date, to_date, is_index, user_id, phase, base_ttl, clock,
            live=live,
        )

    @staticmethod
    def _cached_result(
        normalized: str,
        envelope: Dict[str, Any],
        cache_key: Optional[str],
        phase: str,
        from_date: Optional[str],
        to_date: Optional[str],
        clock: InstrumentClock,
        *,
        background_refresh_triggered: bool = False,
    ) -> DailyFetchResult:
        """Build a cache-hit result serving the requested window from an envelope."""
        stored_ttl = envelope.get("stored_ttl", 0)
        elapsed = time.time() - envelope.get("fetched_at", 0)
        ttl_remaining = max(0, int(stored_ttl - elapsed)) if stored_ttl else None
        window = bars_in_window(
            envelope["bars"], from_date, to_date, clock,
            header=envelope.get("header"), complete=envelope.get("complete", False),
        )
        return DailyFetchResult(
            symbol=normalized,
            data=window.data,
            watermark=window.watermark,
            complete=window.complete,
            header=window.header,
            end_trimmed=window.end_trimmed,
            cached=True,
            ttl_remaining=ttl_remaining,
            background_refresh_triggered=background_refresh_triggered,
            cache_key=cache_key,
            market_phase=phase,
            truncated=envelope.get("truncated"),
        )

    async def _full_fetch(
        self,
        normalized: str,
        from_date: Optional[str],
        to_date: Optional[str],
        is_index: bool,
        user_id: Optional[str],
        phase: str,
        base_ttl: int,
        clock=None,
        live: Optional[bool] = None,
    ) -> DailyFetchResult:
        """Fetch the full series upstream, serialized per series.

        Concurrent cold/stale readers of the same series contend on one lock
        (mirroring :meth:`_delta_refresh`); the leader fetches and fills the
        cache, and followers re-read the freshly filled envelope instead of
        each firing their own blocking upstream fetch. A cancelled waiter just
        releases the lock — it can't poison the others.
        """
        clock = clock or clock_for(normalized, is_index)
        lock = self._get_refresh_lock(f"full:{normalized}:{from_date}:{to_date}:{int(is_index)}")
        async with lock:
            # Double-check: the leader may have filled the cache while we waited.
            cache_key, envelope = await self._find_cached(normalized, "1day", from_date, to_date, is_index, live=live)
            is_live = DailyCacheKeyBuilder._is_live(to_date) if live is None else live
            if (
                envelope is not None
                and (not is_live or window_covers(envelope, from_date, clock))
                and not _needs_refresh(
                    envelope, base_ttl, interval="1day", is_live=is_live,
                    symbol=normalized, is_index=is_index, clock=clock,
                )
            ):
                return self._cached_result(
                    normalized, envelope, cache_key, phase,
                    from_date, to_date, clock,
                )

            try:
                cache_key = self._build_key(normalized, "1day", from_date, to_date, is_index, live=live)
                data, truncated, env = await self._fetch_and_store(
                    cache_key, normalized, "1day", from_date, to_date, is_index, user_id,
                    phase=phase, clock=clock, base_ttl=base_ttl,
                )
                window = bars_in_window(
                    data, from_date, to_date, clock,
                    header=env.get("header"), complete=env.get("complete", False),
                )
                return DailyFetchResult(
                    symbol=normalized,
                    data=window.data,
                    watermark=window.watermark,
                    complete=window.complete,
                    header=window.header,
                    end_trimmed=window.end_trimmed,
                    cached=False,
                    ttl_remaining=env["stored_ttl"],
                    background_refresh_triggered=False,
                    cache_key=cache_key,
                    market_phase=phase,
                    truncated=truncated,
                )

            except Exception as e:
                logger.error(f"Failed to fetch daily data for {normalized}: {e}")
                return DailyFetchResult(
                    symbol=normalized,
                    data=[],
                    cached=False,
                    ttl_remaining=None,
                    background_refresh_triggered=False,
                    market_phase=phase,
                    error=str(e),
                )
