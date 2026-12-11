"""Bars from LangAlpha Data's protocol (v2) bars route, for configured markets.

The route answers a protocol ``Series`` whose header states who published it
and its price treatment, tier and feed scope, so a series is labelled, cached
and credited by what it states: the chain name this source sits under is the
transport, not the publisher. Equities are asked for split-adjusted bars, the
treatment charts and tools show; the route serves that treatment or refuses
(a 422), and a series stating another one is refused here, so the chain falls
through to the next source rather than mixing treatments. A 404 is no data.

Bars only: quotes come from the rest of the chain.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from market_protocol import InstrumentRef, OhlcvBar, market_of, to_canonical
from market_protocol.calendars import MarketCalendar, get_calendar
from market_protocol.enums import OHLCV_SCHEMAS, AssetClass, PriceTreatment
from market_protocol.intervals import schema_for_legacy

from ..base import FetchResult, IntervalNotSupported
from ..market_data_provider import market_matches
from ..normalize import adjusts_nothing, declared_venue, stated_lineage

from .v2_routes import LangAlphaDataV2Routes

#: The chain name a deployment configures this source under.
NAME = "langalpha-data-bars"

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ONE_MS = timedelta(milliseconds=1)
# A daily fetch without a start runs back this far from its end: the route
# answers a missing start with the whole listed history (~6k bars for an old
# listing), all of which would land in the live cache entry.
DAILY_LOOKBACK_DAYS = 365 * 2


def day_bounds_ms(
    from_date: str | None, to_date: str | None, cal: MarketCalendar,
) -> tuple[int | None, int | None]:
    """``YYYY-MM-DD`` trade-date bounds in ms: start of the first, end of the last.

    A trade date starts where the venue calendar *cal* files bars under it,
    which for a venue with an overnight session is the evening before, so the
    window holds the bars the cache files under those dates and no others.
    The last date ends where the next one starts. 9999-12-31 has no next
    date, and its OverflowError would send the chain to another vendor, so it
    ends at its own last millisecond; the route clamps a bound that far out.
    """
    end = None
    if to_date:
        last = date.fromisoformat(to_date[:10])
        try:
            end = cal.trade_date_start_ms(last + timedelta(days=1)) - 1
        except OverflowError:
            day_end = datetime.combine(last, time.max, tzinfo=cal.tz).replace(fold=1)
            end = (day_end - _EPOCH) // _ONE_MS
    start = cal.trade_date_start_ms(date.fromisoformat(from_date[:10])) if from_date else None
    return start, end


class LangAlphaDataBarsSource:
    """``MarketDataSource`` for the bars of *markets*, over LangAlpha Data v2.

    The settings below are a configuration; :class:`LangAlphaDataCnSource`
    is another one.
    """

    #: The one publisher whose series this source serves; None serves any and
    #: credits each to the publisher it states.
    publisher: str | None = None
    #: Ask equities for this treatment, refusing a series stating another.
    asked_treatment: PriceTreatment | None = PriceTreatment.SPLIT_ADJUSTED
    #: Whether the route's ``coverage.truncated`` names sessions missing inside
    #: the window (the CN route's refetch that failed) rather than a size cap.
    truncated_means_missing: bool = False
    #: Intraday widths asked of the route.
    intraday_schemas: frozenset[str] = frozenset(s for s in OHLCV_SCHEMAS if s != "ohlcv-1d")

    def __init__(self, client: LangAlphaDataV2Routes, markets: Iterable[str] = ("all",)) -> None:
        self.client = client
        self.markets = frozenset(markets)

    def _ref(self, symbol: str, is_index: bool) -> InstrumentRef | None:
        """The listing *symbol* names, or None outside this source's markets.

        The route serves other markets too, so a chain or a routing cell that
        reaches this source with another market's symbol is answered with
        nothing, never with a series of a market it was not configured for.
        """
        try:
            ref = to_canonical(
                symbol, asset_class=AssetClass.INDEX if is_index else AssetClass.EQUITY,
            )
        except ValueError:
            return None
        return ref if market_matches(self.markets, market_of(ref)) else None

    def _treatment_for(self, ref: InstrumentRef) -> PriceTreatment | None:
        """The treatment to ask *ref*'s bars at: none where nothing adjusts."""
        if self.asked_treatment is None or adjusts_nothing(ref.asset_class, declared_venue(ref)):
            return None
        return self.asked_treatment

    def _check_header(
        self, header: dict[str, Any], ref: InstrumentRef, asked: PriceTreatment | None, bars: bool,
    ) -> None:
        """Refuse a series this source does not serve, so the chain falls back."""
        publisher = header.get("publisher")
        if self.publisher is None and bars and not publisher:
            # Credited, labelled and judged under the chain name, it would read
            # as the transport's own series and take the live ticks one does.
            raise ValueError(f"{ref.instrument_key} came back as a series that names no publisher")
        if self.publisher and publisher and publisher != self.publisher:
            # Cached, pinned and credited under this source's name, its
            # unsaid fields would be filled from that publisher's declaration.
            raise ValueError(
                f"LangAlpha Data served {ref.instrument_key} as {publisher}'s, not {self.publisher}'s"
            )
        if asked is not None and header.get("price_treatment") != asked.value:
            raise ValueError(
                f"{ref.instrument_key} came back {header.get('price_treatment')}, not {asked.value}"
            )

    async def _bars(
        self, ref: InstrumentRef, schema: str, from_date: str | None, to_date: str | None,
        user_id: str | None,
    ) -> FetchResult:
        start, end = day_bounds_ms(from_date, to_date, get_calendar(ref.calendar_id))
        asked = self._treatment_for(ref)
        # Only a 404 (no vendor has the series) is empty. Anything else raises,
        # a 422 for a treatment no vendor serves included, so a series pinned
        # to this source falls back instead of caching [].
        wire = await self.client.get_bars_v2(
            ref.instrument_key, schema, start_ms=start, end_ms=end,
            price_treatment=asked, user_id=user_id,
        )
        if not wire:
            return FetchResult(bars=[])
        header = wire.get("header") or {}
        self._check_header(header, ref, asked, bool(wire.get("records")))
        # A single-publisher source's publisher is its chain name, so the one
        # its series names (or leaves out) says nothing more.
        lineage = stated_lineage(
            header if self.publisher is None
            else {k: v for k, v in header.items() if k != "publisher"}
        )
        # A record the protocol refuses (a missing or null price) fails the whole
        # series, so the chain falls back instead of caching a bar every reader
        # of it would refuse.
        bars = [
            OhlcvBar.model_validate({**r, "volume": r.get("volume")})
            for r in wire.get("records") or []
        ]
        rows = [
            {
                "time": b.ts_event,
                "open": b.open,
                "high": b.high,
                "low": b.low,
                "close": b.close,
                "volume": b.volume,
            }
            for b in bars
        ]
        # A cut end and sessions missing inside the window (a vendor refetch
        # that failed, a hole the route names in ``gaps``) are told apart; the
        # chain reads either as short of the window, which the cache refills
        # whole rather than from its last bar and never settles as complete.
        coverage = header.get("coverage") or {}
        flagged = bool(coverage.get("truncated"))
        missing = bool(coverage.get("gaps")) or (flagged and self.truncated_means_missing)
        return FetchResult(
            bars=rows, truncated=flagged and not self.truncated_means_missing,
            incomplete=missing, lineage=lineage,
        )

    async def get_daily(
        self,
        symbol: str,
        from_date: str | None = None,
        to_date: str | None = None,
        is_index: bool = False,
        user_id: str | None = None,
    ) -> FetchResult:
        ref = self._ref(symbol, is_index)
        if ref is None:
            return FetchResult(bars=[])
        if not from_date:
            end = datetime.strptime(to_date[:10], "%Y-%m-%d") if to_date else datetime.now(ZoneInfo(ref.tz))
            from_date = (end - timedelta(days=DAILY_LOOKBACK_DAYS)).strftime("%Y-%m-%d")
        return await self._bars(ref, "ohlcv-1d", from_date, to_date, user_id)

    async def get_intraday(
        self,
        symbol: str,
        interval: str,
        from_date: str | None = None,
        to_date: str | None = None,
        is_index: bool = False,
        user_id: str | None = None,
    ) -> FetchResult:
        try:
            schema = schema_for_legacy(interval)
        except ValueError:
            schema = None
        if schema not in self.intraday_schemas:
            raise IntervalNotSupported(f"Interval '{interval}' is not supported by this data source")
        ref = self._ref(symbol, is_index)
        if ref is None:
            return FetchResult(bars=[])
        return await self._bars(ref, schema, from_date, to_date, user_id)

    async def get_snapshots(
        self,
        symbols: list[str],
        asset_type: str = "stocks",
        user_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """No quotes: an entry covering a market's quotes passes them down the chain."""
        return []

    async def close(self) -> None:
        pass  # the shared LangAlpha Data client is closed by its owner
