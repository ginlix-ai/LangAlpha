"""CN A-share market data served by LangAlpha Data's protocol (v2) routes.

The upstream vendor is still Tushare, so this source sits in the chain under
the ``tushare`` name and serves only series published under it: a
configuration of :class:`~.bars_source.LangAlphaDataBarsSource` for one market
and one publisher, asking no treatment (the route's CN default is qfq). A
series states its own treatment and tier in its header, and what it states
labels it; what a header leaves unsaid takes the ``tushare`` declaration (qfq,
dividend-adjusted). Quotes are the realtime print.

A series LangAlpha Data does not have (an index's minutes, intraday older than
its history) returns empty, so the chain falls through exactly as before; an
outage raises, so the chain falls back rather than caching an empty answer.
"""

from __future__ import annotations

from typing import Any

from market_protocol import InstrumentRef, market_of, to_canonical

from .bars_source import LangAlphaDataBarsSource
from .v2_routes import LangAlphaDataV2Routes


def _cn_ref(symbol: str) -> InstrumentRef | None:
    """The ref of a CN listing; ``None`` for any other symbol.

    LangAlpha Data's v2 routes also serve other markets, so a chain or probe that
    reaches this source with a US symbol would otherwise get a US answer
    published under the ``tushare`` name.
    """
    try:
        ref = to_canonical(symbol)
    except ValueError:
        return None
    return ref if market_of(ref) == "cn" else None


class LangAlphaDataCnSource(LangAlphaDataBarsSource):
    """``MarketDataSource`` for CN listings over LangAlpha Data v2."""

    publisher = "tushare"
    asked_treatment = None
    truncated_means_missing = True
    # Widths LangAlpha Data aggregates CN minutes into; it has no 4-hour or seconds bars.
    intraday_schemas = frozenset({"ohlcv-1m", "ohlcv-5m", "ohlcv-15m", "ohlcv-30m", "ohlcv-1h"})

    def __init__(self, client: LangAlphaDataV2Routes) -> None:
        super().__init__(client, markets=("cn",))

    def _ref(self, symbol: str, is_index: bool) -> InstrumentRef | None:
        return _cn_ref(symbol)

    async def get_snapshots(
        self,
        symbols: list[str],
        asset_type: str = "stocks",
        user_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Quotes stamped with the REQUESTED spelling: the chain drops rows it did not ask for."""
        if asset_type == "indices":
            return []
        wanted = {
            s: ref.instrument_key for s in dict.fromkeys(str(s).strip() for s in symbols)
            if s and (ref := _cn_ref(s)) is not None
        }
        if not wanted:
            return []
        # A failure raises rather than answering "no quotes": the chain then
        # records it and still moves every symbol on to the next provider.
        quotes = await self.client.get_quotes_v2(list(wanted), user_id=user_id)
        return [
            self._snapshot(sym, q) for sym, key in wanted.items()
            if (q := quotes.get(key)) is not None
        ]

    @staticmethod
    def _snapshot(symbol: str, q: dict[str, Any]) -> dict[str, Any]:
        volume = q.get("volume")
        row = {
            "symbol": symbol,
            "name": q.get("name"),
            "name_local": q.get("name_local"),
            "price": q.get("price"),
            "change": q.get("change"),
            "change_percent": q.get("change_percent"),
            "previous_close": q.get("previous_close"),
            "open": q.get("open"),
            "high": q.get("high"),
            "low": q.get("low"),
            "volume": int(volume) if volume is not None else None,
            "market_status": None,
            "as_of": q.get("as_of"),
            "early_trading_change_percent": None,
            "late_trading_change_percent": None,
            "overnight_trading_change_percent": None,
        }
        # A quote without a tier gets the chain's declared tier for this source;
        # claiming one here would pre-empt it.
        if q.get("tier"):
            row["tier"] = q["tier"]
        return row

    async def close(self) -> None:
        pass  # the shared LangAlpha Data client is closed by its owner
