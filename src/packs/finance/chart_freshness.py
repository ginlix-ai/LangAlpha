"""Freshness of a served intraday chart, checked against the stock's own quote.

``measure_bars`` reads the venue clock, which expects a bar every minute. A
thin stock has minutes nobody trades in and a feed makes no bar for them, so a
chart about to read late is first held to the newest minute its quote knows.
"""

from typing import Any, Iterable, Optional

from market_protocol import InstrumentRef, Tier
from market_protocol.enums import AssetClass

from src.data_client.freshness import Freshness, allow_for_quiet, may_be_quiet, measure_bars
from src.server.services.cache.quote_cache_service import QuoteCacheService

# Read only for a chart about to be called late. The bars are worth more on time
# than with a corrected label, and a quote that lands later serves the next poll.
_QUOTE_WAIT_S = 1.0


async def measure_chart(
    symbol: str,
    interval: str,
    bars: Iterable[Any],
    *,
    ref: Optional[InstrumentRef],
    tier: Optional[Tier],
    is_index: bool = False,
    source: Optional[str] = None,
    user_id: Optional[str] = None,
) -> Freshness:
    """:func:`measure_bars`, without calling a quiet stock's chart late."""
    freshness = measure_bars(symbol, interval, bars, is_index=is_index, source=source, tier=tier)
    if ref is None or ref.asset_class is AssetClass.INDEX or not may_be_quiet(freshness, tier):
        return freshness
    answer = await QuoteCacheService.get_instance().quotes_within([ref], user_id, _QUOTE_WAIT_S)
    quotes = answer[0] if answer else []
    return allow_for_quiet(freshness, bars, quotes[0][1] if quotes else None)
