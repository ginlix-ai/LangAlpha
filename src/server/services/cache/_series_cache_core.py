"""Shared delta-refresh / pinning / canonical-read core for the OHLCV series caches.

DailyCacheService and IntradayCacheService are the same cache with three
genuine deltas: the schema interval (a live ``interval`` vs the literal
``1day``), which provider method fills the series, and the log wording. This
mixin owns the five subsystems both services share — effective-TTL extension,
per-key refresh locks, publisher pinning, the canonical-key read, and the
watermark delta refresh — and defers the deltas to a few hooks
(:meth:`_fetch_chain`, :meth:`_fetch_from`) plus the
``interval`` threaded through every call. Daily binds ``interval="1day"`` at
its call sites; its provider hooks ignore the interval argument.
"""

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Tuple

from src.config.settings import get_ohlcv_ttl
from src.utils.cache.redis_cache import SAFETY_TTL
from src.data_client.instrument_clock import InstrumentClock, clock_for, series_clock
from src.data_client.base import SeriesFetch, stated_of
from src.data_client.normalize import (
    SeriesBasis,
    StatedLineage,
    bars_regular_only,
    ref_for_key,
    stated_lineage,
)
from src.server.services.cache._ohlcv_envelope import (
    _BASIS_HOLD_TTL,
    _EMPTY_RESULT_TTL,
    _bar_time,
    _build_envelope,
    _merge_bars,
    _parse_envelope,
    bar_trading_date,
    basis_hold_key,
    canonical_series_key,
    extend_series,
    fetch_window,
    hole_left,
    live_hole,
    is_settled_complete,
    pin_key,
    refill_from,
    series_identity,
    series_publisher,
    stored_basis,
    union_window,
)
from src.packs.finance.series_lineage import (
    WRITE_TRIES,
    Act,
    Decision,
    Kind,
    Lineage,
    Why,
    decide,
    hold_record,
    read_series,
    restamp_series,
    write_series,
)

logger = logging.getLogger(__name__)

# Series pin lifetime. Long enough to keep provider stickiness across data-key
# TTL gaps (weekends included); refreshed on every successful fill.
_PIN_TTL = 7 * 24 * 3600

# TTL cap for a series a fallback filled on another basis than the chain head's.
_STAND_IN_TTL = 300

_FetchResult = SeriesFetch


class _PinRead(NamedTuple):
    """The series pin as read once, so the fill's basis check reuses the read
    and the chain-head verdict instead of repeating them."""

    # The pinned publisher, and the treatment its series stated; None: no pin.
    basis: Optional[SeriesBasis]
    # Whether the pinned publisher still heads the chain.
    current: bool

    @property
    def publisher(self) -> Optional[str]:
        return self.basis.source if self.basis is not None else None


def _alone_if_moved(
    decision: Decision, fetched: List[Dict[str, Any]], merged: List[Dict[str, Any]],
    window: Dict[str, Any], start: Optional[str], decided: Callable[[List[Dict[str, Any]]], Decision],
) -> Tuple[Decision, List[Dict[str, Any]], Dict[str, Any]]:
    """``(decision, series, window)`` to write. A rebuild for moved history
    stores the *fetched* series alone, decided again on it: the stored bars
    the merge kept around it are of the history it replaces, and no fetched
    bar checks them (an end-of-day series' newest bar is final, which the
    merge's seam check does not read)."""
    if decision.act is not Act.REBUILD or decision.why is not Why.HISTORY_MOVED or merged is fetched:
        return decision, merged, window
    return decided(fetched), fetched, fetch_window(start)


def _refilled(stored, lineage, fetched, fill, merged, window, start):
    """A refill's ``(decision, series, window)`` (:func:`_alone_if_moved`)."""

    def decided(series):
        return decide(Kind.REFILL, stored, lineage, fetched, fill, series)

    return _alone_if_moved(decided(merged), fetched, merged, window, start, decided)


class _Refetched(NamedTuple):
    """A whole-series refetch, extended over the stored series and decided."""

    delta: List[Dict[str, Any]]
    truncated: bool
    fill: SeriesBasis
    merged: List[Dict[str, Any]]
    window: Dict[str, Any]
    decision: Decision
    # The delta's basis to hold the series off once it is stored: the whole
    # series still continues the cached basis. None for no hold.
    hold: Optional[SeriesBasis]


# Cap on the per-key refresh-lock dict: every distinct historical window mints
# a key, so an unbounded dict is a slow leak. Eviction only touches unlocked
# entries — a lock with a holder or queued waiters always reads locked().
_MAX_REFRESH_LOCKS = 4096


# Strong refs for fire-and-forget refresh tasks: the event loop keeps only
# weak references to tasks, so an unreferenced background refresh can be
# garbage-collected mid-flight.
_BG_TASKS: set[asyncio.Task] = set()


def spawn_bg_task(coro) -> asyncio.Task:
    """``create_task`` with a strong reference held until the task completes."""
    task = asyncio.create_task(coro)
    _BG_TASKS.add(task)
    task.add_done_callback(_BG_TASKS.discard)
    return task


def is_live_window(to_date: Optional[str]) -> bool:
    """True when a series window ending at *to_date* may still grow.

    Compared against the western-most plausible venue-local date (UTC-12),
    not the server's ``date.today()`` — on a UTC host that flips an ET
    window to "historical" at 00:00 UTC, freezing the live evening session.
    A closed window can therefore share the live key. The response still
    ends on the requested trading date.
    """
    if to_date is None:
        return True
    try:
        floor = (datetime.now(timezone.utc) - timedelta(hours=12)).date()
        return to_date >= floor.isoformat()
    except (ValueError, TypeError):
        return True


class _SeriesCacheCore:
    """Delta-refresh / pinning / canonical-read core shared by the OHLCV caches.

    Concrete services mix this in, set ``_refresh_locks`` in ``__new__``, and
    provide the per-service hooks + log wording below.
    """

    _refresh_locks: Dict[str, asyncio.Lock]

    # Per-service log wording (defaults match the intraday service). Threaded
    # through the shared methods so log lines keep their existing prefixes.
    _logger: logging.Logger = logger
    _log_delta: str = "Delta refresh"
    _log_discontinuity: str = "Discontinuity"

    # Provider-routing capability for this series family (daily overrides).
    _capability: str = "intraday"

    # -- per-service hooks (genuine deltas) -------------------------------

    async def _fetch_chain(
        self, provider, symbol: str, interval: str,
        from_date: Optional[str], to_date: Optional[str],
        is_index: bool, user_id: Optional[str],
    ) -> _FetchResult:
        """Full-series fetch via the provider fallback chain → (bars, source, truncated)."""
        raise NotImplementedError

    async def _fetch_from(
        self, provider, publisher: str, symbol: str, interval: str,
        from_date: Optional[str], to_date: Optional[str],
        is_index: bool, user_id: Optional[str],
    ) -> _FetchResult:
        """Full-series fetch from a single pinned publisher → (bars, source, truncated)."""
        raise NotImplementedError

    # Cache/provider access resolves through the concrete service module so each
    # service's collaborators stay independently swappable.
    def _cache_client(self):
        raise NotImplementedError

    async def _provider(self):
        raise NotImplementedError

    # -- helpers ----------------------------------------------------------

    @staticmethod
    def _effective_ttl(base_ttl: int, complete: bool, clock=None) -> int:
        """Extend TTL when market is closed so the key survives until next open."""
        if complete:
            secs = (clock or clock_for(None)).seconds_until_next_open()
            return max(base_ttl, secs) if secs > 0 else base_ttl
        return base_ttl

    async def _series_clock(
        self, symbol: str, interval: str, is_index: bool, publisher: Optional[str],
        entry: Optional[str],
    ) -> InstrumentClock:
        """:func:`series_clock` for a series *publisher* filled through chain
        *entry*, against this family's chain head. The chain is read only when
        the answer can turn on it."""
        intraday = self._capability == "intraday"
        head = None
        if intraday and bars_regular_only(publisher):
            chain = (await self._provider()).source_names_for(
                symbol, self._capability, interval=interval, is_index=is_index,
            )
            head = chain[0] if chain else None
        return series_clock(
            symbol, is_index, intraday=intraday, publisher=publisher, head=head, entry=entry,
        )

    def _sessions(
        self, symbol: str, interval: str, is_index: bool, publisher: Optional[str],
    ) -> Optional[Tuple[InstrumentClock, str]]:
        """The sessions a whole answer *publisher* published covers, as
        :func:`hole_left` reads them; None for a publisher serving every
        session of the listing."""
        if self._capability != "intraday" or not bars_regular_only(publisher):
            return None
        return clock_for(symbol, is_index, regular_only=True), interval

    def _get_refresh_lock(self, cache_key: str) -> asyncio.Lock:
        if cache_key not in self._refresh_locks:
            if len(self._refresh_locks) >= _MAX_REFRESH_LOCKS:
                for stale in [k for k, lk in self._refresh_locks.items() if not lk.locked()]:
                    del self._refresh_locks[stale]
            self._refresh_locks[cache_key] = asyncio.Lock()
        return self._refresh_locks[cache_key]

    @staticmethod
    def _is_live(to_date: Optional[str]) -> bool:
        return is_live_window(to_date)

    @staticmethod
    def _delta_from(
        existing_bars: List[Dict[str, Any]], watermark, clock: InstrumentClock,
    ) -> Optional[str]:
        """Start date for a delta refetch: the last cached bar strictly BEFORE
        the watermark.

        Starting at the watermark itself (the forming bar) leaves the delta
        with no bar the discontinuity guard may compare — on a daily series
        that is *every* refresh, so an upstream re-base (a qfq provider
        re-basing its whole history on a corporate action, or any provider's
        split re-adjustment) splices in as a permanent step at the seam. One
        bar of overlap costs nothing and gives the guard something to check.
        The date is that bar's trading date, which a provider reading the
        window by trading date starts at or before the bar.
        """
        if watermark:
            for bar in reversed(existing_bars or []):
                t = _bar_time(bar)
                if t and t < watermark:
                    return bar_trading_date(t, clock)
        return bar_trading_date(watermark, clock)

    def _build_key(
        self, symbol: str, interval: str,
        from_date: Optional[str], to_date: Optional[str], is_index: bool,
        live: Optional[bool] = None,
    ) -> str:
        """``live=None`` derives liveness from the date heuristic; an explicit
        bool overrides it — a bounded paging window must never share the
        window-less live key just because its right edge is near today."""
        return canonical_series_key(
            symbol, interval, from_date, to_date,
            is_index=is_index,
            live=self._is_live(to_date) if live is None else live,
        )

    # -- dual-read --------------------------------------------------------

    async def _find_cached(
        self, symbol: str, interval: str,
        from_date: Optional[str], to_date: Optional[str], is_index: bool,
        live: Optional[bool] = None,
    ) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
        """Canonical-key lookup: ``(cache_key, envelope)`` on a hit,
        ``(None, None)`` on a miss."""
        key = self._build_key(symbol, interval, from_date, to_date, is_index, live=live)
        envelope = _parse_envelope(await self._cache_client().get(key))
        if envelope is not None:
            return key, envelope
        return None, None

    # -- pinning ----------------------------------------------------------

    async def _read_pin(self, symbol: str, interval: str, is_index: bool) -> _PinRead:
        """The series pin: its publisher, the treatment and feed scope its
        series stated, and whether it still heads the chain. A pin that cannot
        be read, or names a value this build does not know, reads as none.
        A pin naming only its publisher (the previous build's) is that
        publisher's series as its declaration resolves it, which is what that
        build stored under it."""
        try:
            pin = await self._cache_client().get(pin_key(symbol, interval, is_index))
        except Exception:
            pin = None
        publisher = pin.get("publisher") if isinstance(pin, dict) else None
        if not publisher:
            return _PinRead(None, False)
        try:
            stated = stated_lineage({
                "price_treatment": pin.get("price_treatment"), "feed_scope": pin.get("feed_scope"),
            })
        except ValueError:
            return _PinRead(None, False)
        ref = ref_for_key(series_identity(symbol, interval, is_index)[0])
        current = self._pin_is_current(await self._provider(), publisher, symbol, interval, is_index)
        return _PinRead(SeriesBasis.of(publisher, ref, stated), current)

    def _pin_is_current(
        self, provider, pinned: str, symbol: str, interval: str, is_index: bool,
    ) -> bool:
        """Whether *pinned* still heads the chain for this series.

        A pin keeps a series on one publisher across transient chain failures.
        Moving the head, whether a re-probed ruleset moves the cell or the
        configured provider order changes, is a deliberate operator decision
        and must win over that stickiness, or the old publisher would serve
        until the 7-day pin lapsed, which a watched symbol never lets happen.
        The chain's order is the provider's own, the ruleset cell when there
        is one and the configured order otherwise.
        """
        names = provider.source_names_for(
            symbol, self._capability, interval=interval, is_index=is_index,
        )
        return not names or names[0] == pinned

    @staticmethod
    def _pin_item(
        symbol: str, interval: str, is_index: bool, fill: SeriesBasis,
    ) -> Tuple[str, Dict[str, Any], int]:
        """*fill*'s publisher as the series pin, with the treatment and feed
        scope its series stated (with its publisher's declaration they resolve
        the basis :meth:`SeriesBasis.prices_like` compares). A build that
        reads only the publisher ignores them. Written with the series it
        describes (:func:`write_series`), so a pin never names a series the
        cache did not store."""
        pin: Dict[str, Any] = {"publisher": fill.source}
        if fill.stated is not None and fill.stated.treatment:
            pin["price_treatment"] = fill.stated.treatment.value
        if fill.stated is not None and fill.stated.feed_scope:
            pin["feed_scope"] = fill.stated.feed_scope.value
        return pin_key(symbol, interval, is_index), pin, _PIN_TTL

    async def _may_repin(
        self, symbol: str, interval: str, is_index: bool, fill: SeriesBasis,
        pin: Optional[_PinRead] = None,
    ) -> bool:
        """Whether a series stored from *fill* takes the pin.

        A substitute whose bars do not compare with the pinned series'
        (:meth:`SeriesBasis.prices_like`, on resolved bases) standing in for a
        pin that still heads the chain leaves the pin alone, or a single
        timeout would freeze the substitute's basis in for the pin's whole
        lifetime; a swap whose bars compare re-pins, and so does any fill once
        the chain's head moved off the pinned publisher.
        """
        pin = pin or await self._read_pin(symbol, interval, is_index)
        pinned = pin.basis
        if pinned is None or pinned.source == fill.source or fill.prices_like(pinned):
            return True
        if not pin.current:
            self._logger.info(
                "Re-routed %s %s: pinned publisher %s (%s) superseded by %s (%s), re-pinning",
                symbol, interval, pinned.source, pinned.treatment, fill.source, fill.treatment,
            )
            return True
        self._logger.warning(
            "Pinned publisher %s (%s) unavailable for %s %s, %s (%s) answered: keeping the pin",
            pinned.source, pinned.treatment, symbol, interval, fill.source, fill.treatment,
        )
        return False

    @staticmethod
    def _basis_of(
        symbol: str, interval: str, is_index: bool, source: Optional[str],
        stated: Optional[StatedLineage],
    ) -> SeriesBasis:
        """The basis a series of *source* is on: what it *stated*, else what
        *source* declares for the instrument."""
        ref = ref_for_key(series_identity(symbol, interval, is_index)[0])
        return SeriesBasis.of(source, ref, stated)

    async def _fetch_and_store(
        self, cache_key: str, symbol: str, interval: str,
        from_date: Optional[str], to_date: Optional[str],
        is_index: bool, user_id: Optional[str],
        *, phase: str, clock, base_ttl: int,
    ) -> Tuple[List[Dict[str, Any]], bool, Dict[str, Any]]:
        """Full fetch honoring the series pin, stored under *cache_key*;
        returns ``(bars, truncated, envelope)``, *bars* being the stored series
        (the fetch extended by what the stored series holds before it).

        The pinned publisher goes first, then the normal fallback chain (which
        re-pins on store). The pin picks the publisher once; the store checks
        the pin read after each read of the series, the one its fenced write
        lands on. An empty pinned answer
        is a miss, as it is inside the chain: an empty fill never re-pins, so
        accepting it would keep a publisher that stopped serving the series
        pinned, and the series empty, until the pin lapsed. What the fill does
        to the series stored under *cache_key* is :func:`decide`'s.
        """
        provider = await self._provider()
        pin = await self._read_pin(symbol, interval, is_index)
        pinned, current = pin.publisher, pin.current
        if pinned and not current:
            self._logger.info(
                "Pin %s for %s %s no longer heads the chain — using the chain",
                pinned, symbol, interval,
            )
        fetched: Optional[_FetchResult] = None
        head_answered = False
        if current:
            try:
                fetched = await self._fetch_from(
                    provider, pinned, symbol, interval, from_date, to_date, is_index, user_id,
                )
                head_answered = True
            except Exception as e:
                self._logger.warning(
                    "Pinned publisher %s failed for %s %s (%s) — falling back to chain",
                    pinned, symbol, interval, e,
                )
        pinned_empty: Optional[_FetchResult] = None
        if fetched is not None and not fetched[0]:
            self._logger.info(
                "Pinned publisher %s returned no bars for %s %s — falling back to chain",
                pinned, symbol, interval,
            )
            pinned_empty, fetched = fetched, None
        if fetched is None:
            try:
                fetched = await self._fetch_chain(
                    provider, symbol, interval, from_date, to_date, is_index, user_id,
                )
            except Exception:
                # The chain failing outright leaves the pinned empty answer as
                # the best one, and storing it keeps the empty-result TTL
                # damping repeat fetches.
                if pinned_empty is None:
                    raise
                fetched = pinned_empty
        bars, source, truncated = fetched
        fill = self._basis_of(symbol, interval, is_index, source, stated_of(fetched))
        names = provider.source_names_for(
            symbol, self._capability, interval=interval, is_index=is_index,
        )
        head = names[0] if names else None
        cache = self._cache_client()
        live = cache_key == self._build_key(symbol, interval, None, None, is_index, live=True)
        for _ in range(WRITE_TRIES):
            # Read after the fetch, not before it: another worker may have
            # widened the series meanwhile, and extending the older read would
            # undo that. A write that worker beat is decided again here.
            raw, lineage = await read_series(cache, cache_key)
            stored = _parse_envelope(raw)
            # Every pin is written with a series, so one written since this
            # read moves the write count and refuses this write.
            pin = await self._read_pin(symbol, interval, is_index)
            if lineage.last is None and not lineage.unknown and pin.basis is not None and live:
                # No record of the live series' last basis (the previous build
                # kept none): its pin names the series that build stored.
                lineage = lineage._replace(last=pin.basis)
            series, window = extend_series(stored, bars, fill, from_date, clock=clock)
            tail = (stored or {}).get("bars") or [{}]

            def decided(series):
                return decide(
                    Kind.FILL, stored, lineage, bars, fill, series, from_date=from_date, head=head,
                    to_tail=to_date is None or to_date[:10] >= (
                        bar_trading_date(_bar_time(tail[-1]), clock) or to_date[:10]
                    ),
                )

            decision, series, window = _alone_if_moved(
                decided(series), bars, series, window, from_date, decided,
            )
            if decision.act is Act.KEEP:
                self._logger.info(
                    "Fill for %s %s from=%s to=%s from %s %s: keeping the %d cached bars",
                    symbol, interval, from_date, to_date, source, decision.why.value,
                    len(stored["bars"]),
                )
                # Only the head's own answer for a start says it has nothing
                # older (the chain names an all-empty answer for the first
                # source that gave it); after a head failure, or an empty
                # default answer, a later request asks again.
                window = stored["window"]
                if decision.why is Why.SHORTER and from_date is not None and (
                    head_answered or (head and source == head)
                ):
                    window = union_window(window, fetch_window(from_date))
                # The series kept is the stored one: only its own publisher's
                # sessions say a hole in it has nothing to fill.
                hole = hole_left(
                    stored, bars, stored["bars"], tried=True,
                    sessions=self._sessions(symbol, interval, is_index, series_publisher(stored["header"])),
                )
                kept_raw = {k: v for k, v in raw.items() if k != "refetch"}
                if hole:
                    kept_raw["refetch"] = list(hole)
                kept, written = await self._keep_series(
                    cache_key, {**kept_raw, "window": window}, stored, lineage,
                )
                if written is not False:
                    return stored["bars"], bool(stored.get("truncated")), kept
                continue
            envelope = await self._store_fill(
                cache_key, symbol, interval, is_index, series,
                self._basis_of(symbol, interval, is_index, source, decision.stated), truncated,
                phase=phase, base_ttl=base_ttl, decision=decision, lineage=lineage, pin=pin,
                window=window, stored=stored, fetched=bars, whole=True,
            )
            if envelope is not None:
                return series, truncated, envelope
        # Other workers kept moving the series: serve what the key stores, never
        # a series it does not.
        raw, _ = await read_series(cache, cache_key)
        stored = _parse_envelope(raw)
        if stored is None:
            raise RuntimeError(f"{cache_key}: the series kept moving under this fill")
        return stored["bars"], bool(stored.get("truncated")), raw

    async def _basis_held(self, cache_key: str, generation: int, fill: SeriesBasis) -> bool:
        """Whether *cache_key*'s series, of *generation*, is held off deltas on *fill*."""
        try:
            hold = await self._cache_client().get(basis_hold_key(cache_key))
        except Exception:
            return False
        return hold == hold_record(generation, fill)

    async def _store_fill(
        self, cache_key: str, symbol: str, interval: str, is_index: bool,
        bars: List[Dict[str, Any]], fill: SeriesBasis, truncated: bool,
        *, phase: str, base_ttl: int, decision: Decision = Decision(Act.REPLACE),
        lineage: Lineage = Lineage(0, None), pin: Optional[_PinRead] = None,
        window: Optional[Dict[str, Any]] = None, hold: Optional[SeriesBasis] = None,
        stored: Optional[Dict[str, Any]] = None, fetched: Optional[List[Dict[str, Any]]] = None,
        whole: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Write one series as *decision* says (:func:`write_series`), with
        its pin and any hold; returns the envelope, or None when another write
        landed since *lineage* was read and nothing of this one did.

        The pin and a *hold* (off deltas on that basis, for the series'
        generation) describe the series as stored, so each is written with it
        and only if it lands, and the pin only for the live series: a history
        page's key holds what that page stated, and the live series' fallback
        decisions read the pin.

        *fill* is the written series' basis (what it states, resolved), and
        it feeds the pin check, the settle check and the header alike. An
        empty series gets the short empty TTL and never re-pins; a series
        whose fill names no publisher keeps the stored one's (*stored*, the
        series *bars* were built over from the *fetched* ones; None: all of
        them, over nothing), and so does a hole it had that they do not
        span (:func:`hole_left`); a *whole* fetch, which a read makes for
        it, restarts its cooldown and may end it.
        *phase* is the listing's when the request began; the series is
        stored on the clock its publisher is judged on (:meth:`_series_clock`),
        which reads that phase.
        """
        instrument_key, schema = series_identity(symbol, interval, is_index)
        ref = ref_for_key(instrument_key)
        basis = fill
        prior = stored_basis(stored)
        if not fill.source and prior is not None:
            basis = SeriesBasis.of(prior.source, ref, fill.stated)
        clock = await self._series_clock(symbol, interval, is_index, basis.publisher, basis.source)
        series_phase = clock.phase_reading(phase)
        complete = is_settled_complete(series_phase, bars, clock, basis.tier)
        ttl = self._effective_ttl(base_ttl, complete, clock)
        # A TTL of 0 or less has the cache keep the key its safety TTL: the
        # envelope and the lineage's lifetime say what the key gets.
        ttl = ttl if ttl > 0 else SAFETY_TTL
        if not bars:
            ttl = _EMPTY_RESULT_TTL
        elif fill.source:
            names = (await self._provider()).source_names_for(
                symbol, self._capability, interval=interval, is_index=is_index,
            )
            head = names[0] if names else None
            if head and head != fill.source:
                if pin is not None and pin.publisher == head:
                    head_basis = pin.basis
                else:
                    head_basis = SeriesBasis.of(head, ref)
                if not basis.prices_like(head_basis):
                    # Kept briefly: a window cached from the stand-in would
                    # outlive the outage, and a chart paging back would join it
                    # to the head's series across an adjustment seam.
                    ttl = min(ttl, _STAND_IN_TTL)
        live = cache_key == self._build_key(symbol, interval, None, None, is_index, live=True)
        repin = bool(bars and fill.source and live) and await self._may_repin(
            symbol, interval, is_index, fill, pin,
        )

        def extra(generation: int):
            if repin:
                yield self._pin_item(symbol, interval, is_index, fill)
            if hold is not None:
                yield basis_hold_key(cache_key), hold_record(generation, hold), _BASIS_HOLD_TTL

        def build(generation: int) -> Dict[str, Any]:
            return _build_envelope(
                bars, series_phase, complete, stored_ttl=ttl, truncated=truncated,
                data_date=clock.current_trading_date(),
                instrument_key=instrument_key, schema=schema,
                revision=generation, window=window, basis=basis,
                refetch=hole_left(
                    stored, bars if fetched is None else fetched, bars, tried=whole,
                    sessions=self._sessions(symbol, interval, is_index, basis.publisher) if whole else None,
                ),
            )

        envelope, written = await write_series(
            self._cache_client(), cache_key, decision, lineage, build, ttl, basis, extra,
            fetched=fetched,
        )
        if written is False:
            return None
        if written is None:
            # No cache to store it in: the caller serves it uncached.
            return envelope
        if decision.act is Act.REBUILD:
            self._logger.warning(
                "%s: %s from %s %s → generation %d",
                cache_key, decision.act.value, basis.source, decision.why.value,
                envelope["header"]["revision"],
            )
        if hold is not None:
            self._logger.warning(
                "%s for %s: %s states %s for the delta window but not for the "
                "whole series; holding the cached basis for %ds",
                self._log_delta, cache_key, fill.source, hold.changes_from(fill), _BASIS_HOLD_TTL,
            )
        return envelope

    # -- delta refresh ----------------------------------------------------

    async def _keep_series(
        self, cache_key: str, raw: Dict[str, Any], envelope: Dict[str, Any], lineage: Lineage,
    ) -> Tuple[Dict[str, Any], Optional[bool]]:
        """Rewrite the stored series unchanged but for ``fetched_at``; returns
        it and whether it was written (:func:`restamp_series`).

        A refresh that produced nothing still asked upstream, so restamping
        paces the next soft-TTL retry instead of letting every read spawn
        another. Bars, flags, publisher and revision stay as they were, and so
        does the key's expiry: ``stored_ttl`` becomes what is left of it. The
        rewrite is fenced on the generation read (:func:`restamp_series`).
        """
        now = time.time()
        remaining = int(envelope.get("stored_ttl", 0) - (now - envelope.get("fetched_at", 0)))
        ttl = max(remaining, _EMPTY_RESULT_TTL)
        kept = {**raw, "stored_ttl": ttl}
        if isinstance(raw.get("header"), dict):
            kept["header"] = {**raw["header"], "fetched_at": now}
        else:
            kept["fetched_at"] = now
        return kept, await restamp_series(self._cache_client(), cache_key, kept, ttl, lineage)

    async def _note_repair(self, cache_key: str) -> None:
        """Record that a whole fetch for the hole *cache_key*'s series marks
        failed: the hole stays marked and its cooldown runs from now, so the
        next read serves the series rather than fetching again at once."""
        try:
            raw, lineage = await read_series(self._cache_client(), cache_key)
            stored = _parse_envelope(raw) if raw else None
            hole = live_hole(stored)
            if hole is not None:
                kept = {**raw, "refetch": list(hole._replace(tried=time.time()))}
                await self._keep_series(cache_key, kept, stored, lineage)
        except Exception:
            self._logger.debug("could not record the failed hole fetch for %s", cache_key, exc_info=True)

    async def _retry_head(
        self, provider, head: str, cache_key: str, symbol: str, interval: str,
        is_index: bool, user_id: Optional[str], from_date: Optional[str] = None,
    ) -> Optional[_FetchResult]:
        """The whole series from *head*, or None while it stays out.

        A series a fallback filled carries the substitute as its publisher,
        and so does one whose chain head moved after it was filled. The two
        may differ in basis, so the head can only replace the series whole,
        and until it answers the stored series keeps extending by delta. An
        outage then costs one failed call per refresh, not a full refetch.
        """
        try:
            fetched = await self._fetch_from(
                provider, head, symbol, interval, from_date, None, is_index, user_id,
            )
        except Exception as e:
            self._logger.info(
                "%s for %s: chain head %s still unavailable (%s)",
                self._log_delta, cache_key, head, e,
            )
            return None
        if not fetched[0]:
            self._logger.info(
                "%s for %s: chain head %s returned no bars",
                self._log_delta, cache_key, head,
            )
            return None
        return fetched

    async def _refetch_across(
        self, refused: Decision, cache_key: str, fetch, basis_of, start: Optional[str],
        envelope: Dict[str, Any], fill: SeriesBasis, held: SeriesBasis,
        lineage: Lineage, clock: InstrumentClock,
    ) -> _Refetched:
        """The whole series from *start*, refetched because a delta on *fill*
        could not be spliced onto the stored series (*refused*), extended
        over it and decided as a refill.

        Final history moved upstream (an adjustment or correction), or the
        delta states another basis (a treatment or feed scope, end of day
        over a live series, or another publisher's series its chain entry now
        carries): never splice across either. A whole series that
        still continues the cached basis, where only the delta's window said
        otherwise, is the source disagreeing with itself, not a change: it is
        stored as any refill is, and with it a hold off deltas on *fill* for
        the series' generation (:data:`_BASIS_HOLD_TTL`).
        """
        reason = refused.why.value
        if refused.why is Why.BASIS_MOVED:
            reason = f"{reason} ({fill.changes_from(held)})"
        self._logger.warning(
            "%s for %s: delta %s → full re-fetch (at generation %d)",
            self._log_discontinuity, cache_key, reason, lineage.generation,
        )
        fetched = await fetch(start)
        delta, source, truncated = fetched
        whole = basis_of(source, stated_of(fetched))
        hold = None
        if refused.why is Why.BASIS_MOVED and delta and whole.continues(held):
            hold = fill
        merged, window = extend_series(envelope, delta, whole, start, clock=clock)

        def decided(series):
            return decide(
                Kind.REFILL, envelope, lineage, delta, whole, series,
                history_moved=refused.why is Why.HISTORY_MOVED,
            )

        decision, merged, window = _alone_if_moved(decided(merged), delta, merged, window, start, decided)
        return _Refetched(
            delta, truncated, basis_of(source, decision.stated), merged, window, decision, hold,
        )

    async def _delta_refresh(
        self, cache_key: str, symbol: str, interval: str,
        is_index: bool = False, user_id: Optional[str] = None,
    ) -> None:
        """Background delta refresh: fetch only from the watermark onward, merge."""
        lock = self._get_refresh_lock(cache_key)
        if lock.locked():
            self._logger.debug("%s already in progress for %s", self._log_delta, cache_key)
            return

        async with lock:
            try:
                cache = self._cache_client()
                provider = await self._provider()

                # Re-read envelope (may have been updated by another refresh)
                raw, lineage = await read_series(cache, cache_key)
                envelope = _parse_envelope(raw) if raw else None

                header = (envelope or {}).get("header") or {}
                publisher = header.get("publisher")
                held = stored_basis(envelope)
                phase = clock_for(symbol, is_index).market_phase()
                clock = await self._series_clock(
                    symbol, interval, is_index, series_publisher(header), publisher,
                )
                closed = clock.phase_reading(phase) == "closed"

                if envelope and envelope.get("complete") and closed and not envelope.get("truncated"):
                    # Still closed — nothing to do. A truncated series is still
                    # short of its window, so it refills whole below.
                    return

                watermark = envelope["watermark"] if envelope else None
                existing_bars = envelope["bars"] if envelope else []
                window = (envelope or {}).get("window")
                start = refill_from(envelope, clock)
                read_from = publisher
                pin: Optional[_PinRead] = None
                refill: Optional[_FetchResult] = None
                rerouted = False
                chain = provider.source_names_for(
                    symbol, self._capability, interval=interval, is_index=is_index,
                )
                if publisher and chain and chain[0] != publisher:
                    # A fallback filled the series, or the chain's head moved
                    # since. Either way the head replaces it whole once it
                    # answers; until then the series extends from its own
                    # publisher, unless that publisher has left the chain.
                    pin = await self._read_pin(symbol, interval, is_index)
                    refill = await self._retry_head(
                        provider, chain[0], cache_key, symbol, interval, is_index, user_id,
                        start,
                    )
                    if refill is None and publisher not in chain:
                        rerouted = True
                        read_from = None
                        self._logger.info(
                            "%s for %s: publisher %s left the chain → full re-fetch",
                            self._log_delta, cache_key, publisher,
                        )

                async def fetch(from_date, to_date=None):
                    # A pinned series only refills from its own publisher —
                    # splicing another provider's bars is silent blending.
                    if read_from:
                        return await self._fetch_from(
                            provider, read_from, symbol, interval,
                            from_date, to_date, is_index, user_id,
                        )
                    return await self._fetch_chain(
                        provider, symbol, interval,
                        from_date, to_date, is_index, user_id,
                    )

                def basis_of(source, stated):
                    return self._basis_of(symbol, interval, is_index, source, stated)

                hold = None
                if refill is not None or rerouted or (envelope and envelope.get("truncated")):
                    if refill is not None:
                        fetched, whole = refill, start
                    else:
                        # Truncated base or re-routed publisher — full re-fetch
                        # instead of delta. A truncated series refills on the
                        # default window: asking again for the window that came
                        # back cut would come back cut again, every refresh, and
                        # the older bars it holds are kept in front.
                        whole = None if envelope and envelope.get("truncated") else start
                        fetched = await fetch(whole)
                    delta, source, truncated = fetched
                    fill = basis_of(source, stated_of(fetched))
                    merged, window = extend_series(
                        envelope, delta, fill, whole,
                        cut=refill is None and whole is None, clock=clock,
                    )
                    decision, merged, window = _refilled(envelope, lineage, delta, fill, merged, window, whole)
                    fill = basis_of(source, decision.stated)
                elif watermark and existing_bars:
                    # Normal delta refresh. Watermark is Unix ms; the delta
                    # from_date is a trading date on the symbol's calendar.
                    fetched = await fetch(self._delta_from(existing_bars, watermark, clock))
                    delta, source, truncated = fetched
                    # Nothing new: the stored series keeps what it stated.
                    fill = basis_of(source, stated_of(fetched) if delta else held.stated)
                    merged = _merge_bars(existing_bars, delta, watermark)
                    decision = decide(Kind.DELTA, envelope, lineage, delta, fill, merged)
                    if decision.act is Act.REFETCH:
                        if decision.why is Why.BASIS_MOVED and await self._basis_held(
                            cache_key, lineage.generation, fill,
                        ):
                            # The whole series continued the cached basis a
                            # moment ago; until the hold lapses the window's same
                            # other statement is not worth another whole fetch.
                            await self._keep_series(cache_key, raw, envelope, lineage)
                            return
                        delta, truncated, fill, merged, window, decision, hold = await self._refetch_across(
                            decision, cache_key, fetch, basis_of, start, envelope, fill, held,
                            lineage, clock,
                        )
                    else:
                        fill = basis_of(source, decision.stated)
                else:
                    delta_from = self._delta_from(existing_bars, watermark, clock)
                    fetched = await fetch(delta_from)
                    delta, source, truncated = fetched
                    fill = basis_of(source, stated_of(fetched))
                    merged, window = extend_series(envelope, delta, fill, delta_from, clock=clock)
                    decision, merged, window = _refilled(envelope, lineage, delta, fill, merged, window, delta_from)
                    fill = basis_of(source, decision.stated)

                if not merged and existing_bars:
                    # A full re-fetch that answered empty (an upstream 500
                    # read as no data) must not replace a good series.
                    self._logger.info(
                        "%s for %s: full re-fetch returned no bars, keeping %d cached",
                        self._log_delta, cache_key, len(existing_bars),
                    )
                    await self._keep_series(cache_key, raw, envelope, lineage)
                    return

                stored = await self._store_fill(
                    cache_key, symbol, interval, is_index, merged, fill, truncated,
                    phase=phase, base_ttl=get_ohlcv_ttl(interval), decision=decision,
                    lineage=lineage, pin=pin, window=window, hold=hold,
                    stored=envelope, fetched=delta,
                )
                if stored is None:
                    # Another worker wrote the series since it was read; the
                    # next refresh decides on what it stored.
                    self._logger.debug("%s for %s: another worker wrote first", self._log_delta, cache_key)
                    return
                self._logger.debug(
                    "%s for %s: fetched %d bars, total %d, phase=%s, complete=%s",
                    self._log_delta, cache_key, len(delta), len(merged), phase,
                    stored["complete"],
                )

            except Exception as e:
                self._logger.warning("%s failed for %s: %s", self._log_delta, cache_key, e)
