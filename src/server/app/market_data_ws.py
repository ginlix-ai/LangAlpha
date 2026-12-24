"""
WebSocket proxy for LangAlpha Data real-time market aggregates.

Authenticates the frontend WebSocket via Supabase JWT, then registers
the client as a consumer of the MarketDataFeed.  Messages
from the shared upstream connection are forwarded to each client based
on their symbol subscriptions.

WS ticks are also written into the Redis OHLCV cache so that REST
reads always reflect near-real-time data (WS-fed cache).

The entire router is only registered when ``LANGALPHA_DATA_ENABLED`` is
true (i.e. ``LANGALPHA_DATA_URL`` is set): see ``src/packs/finance/pack.py``.
"""

import asyncio
import json
import logging
import re
import time as _time
from typing import Optional, Union
from uuid import uuid4

from fastapi import APIRouter, Query, WebSocket, WebSocketDisconnect, status

from market_protocol.enums import Tier

from src.data_client.base import stated_of
from src.data_client.instrument_clock import clock_for
from src.data_client.normalize import (
    SeriesBasis,
    StatedLineage,
    bars_regular_only,
    ref_for_key,
    series_lineage,
)
from src.server.auth.ws_auth import authenticate_websocket
from src.server.services.account import ACCOUNT_SUSPENDED, AccountSuspended, admit
from src.server.services.cache._ohlcv_envelope import (
    _build_envelope,
    _parse_envelope,
    canonical_series_key,
    fetch_window,
    hole_left,
    mark_hole,
    series_identity,
    stored_basis,
)
from src.packs.finance.series_lineage import (
    WRITE_TRIES,
    Kind,
    Why,
    decide,
    final_after,
    read_series,
    write_series,
)
from src.server.services.cache._series_cache_core import spawn_bg_task
from src.server.services.market_data_feed import MarketDataFeed, to_protocol_record
from src.utils.cache.redis_cache import get_cache_client
from src.utils.cache.slot_guard import SlotLease, lease_slot
from src.utils.refusals import refused
from src.packs.finance.market_hours import current_trading_date
from src.observability import (
    safe_add,
    safe_record,
    ws_connection_duration_seconds,
    ws_connections_active,
    ws_disconnects,
    ws_messages_sent,
)

logger = logging.getLogger(__name__)

router = APIRouter()

_ALLOWED_MARKETS = {"stock", "index"}

# Map WS interval param → cache interval key
_WS_INTERVAL_TO_CACHE: dict[str, str] = {
    "second": "1s",
    "minute": "1min",
}

_WS_CACHE_TTL = 30  # seconds — longer TTL survives brief WS hiccups
_WS_SOURCE = "langalpha-data"  # must match config.yaml provider name

# ---------------------------------------------------------------------------
# Throttled tick buffer — avoids flooding Redis with one write per tick
# ---------------------------------------------------------------------------
_FLUSH_INTERVAL = 2.0  # seconds between Redis writes per cache key
_last_flush: dict[str, float] = {}  # cache_key → last flush time
_pending_bars: dict[str, list[dict]] = {}  # cache_key → bars since last flush
# cache_key → the tier of the feed each pending bar's tick came on, by bar
# time: one buffer takes every subscription's ticks of an instrument and interval.
_pending_tiers: dict[str, dict[int, Tier]] = {}
_scheduled_flushes: dict[str, asyncio.Task] = {}  # cache_key → pending delayed flush

# Per-connection hardening: bound subscribe frames so an authenticated client
# can't inflate feed refcounts or upstream subscription frames without limit.
_MAX_WS_SYMBOLS = 200
_MAX_SYMBOL_LEN = 24
# What a subscribe may name: a ticker (AAPL, BRK.B, BRK-B, 0700.HK, M&M.NS),
# an instrument key (AAPL.XNAS, SPX.INDEX, BTC-USD.CRYPTO), a Yahoo future or
# FX rate (ES=F, EURUSD=X), an index (^GSPC, I:SPX) or a prefixed pair
# (X:BTCUSD). Matched upper-cased. Anything else is refused before it reaches
# the shared upstream connection, whose subscribe takes ``*`` for every symbol
# and joins symbols into one comma-separated channel list.
_SYMBOL_RE = re.compile(r"(?:\^|[A-Z]:)?[A-Z0-9]+(?:[.&=-][A-Z0-9]+)*")

# Per user, across every worker: a ZSET of connection ids in Redis
# (``slot_guard``). A browser tab can hold a few sockets (Market View, a chart,
# the menubar and thread quotes), and a user may have several tabs and the
# desktop app open. A live connection renews its slot every ``_WATCH_S``; one
# whose worker died stops renewing and is reaped after ``_SLOT_STALE_S``.
_MAX_WS_CONNECTIONS_PER_USER = 20
_WATCH_S = 30.0
_SLOT_STALE_S = 120

# Close codes after accept. 1008 tells the web client not to reconnect, which
# is right for a suspended account; an expired session reconnects with a fresh
# token, so it gets a code of its own.
_CLOSE_SESSION_EXPIRED = 4001

# How long the clean-up of a closing connection (leaving the feed, flushing
# buffered bars) may take before the socket is closed regardless.
_CLEANUP_TIMEOUT_S = 5.0


def connections_key(user_id: str) -> str:
    return f"market_data_ws:conns:{user_id}"


async def _watch_connection(
    user_id: str, slot: SlotLease, expires_at: Optional[float]
) -> tuple[int, str, str]:
    """Keep a live connection's slot and end the connection when its session
    does: returns ``(close code, close reason, disconnect metric reason)``
    once the token expires or the account is suspended; runs until cancelled
    otherwise. ``expires_at`` is None only for the local identity
    (``HOST_MODE=oss``), which has no session to expire or account to
    suspend."""
    while True:
        delay = _WATCH_S
        if expires_at is not None:
            delay = max(0.0, min(delay, expires_at - _time.time()))
        await asyncio.sleep(delay)
        if expires_at is not None and _time.time() >= expires_at:
            return _CLOSE_SESSION_EXPIRED, "Session expired", "session_expired"
        await slot.renew()
        if expires_at is not None:
            try:
                await admit(user_id)
            except AccountSuspended:
                refused(
                    logger, "market_data_ws.account_suspended",
                    "market data websocket of user %s closed with 1008: the account is suspended",
                    user_id, key=user_id,
                )
                return status.WS_1008_POLICY_VIOLATION, ACCOUNT_SUSPENDED, "account_suspended"
            except Exception as e:
                # A read that failed is not a suspension: the stream stays and
                # the next tick asks again.
                logger.debug("WS account re-check failed", exc_info=True)
                refused(
                    logger, "market_data_ws.account_check_failed",
                    "market data websocket of user %s kept open: the account re-check failed (%s)",
                    user_id, type(e).__name__, key="admit",
                )


def _watch_failed(user_id: str, error: Optional[BaseException]) -> None:
    refused(
        logger, "market_data_ws.watch_failed",
        "market data websocket of user %s closed: its slot and session watcher failed (%s)",
        user_id, type(error).__name__, key=user_id,
    )

# Track completed backfills to avoid re-triggering after TTL expiry
_backfill_done: dict[str, str] = {}  # cache_key → data_date
_backfill_in_progress: set[str] = set()

# Intervals whose cache gets a REST backfill on the first WS tick. The 1s
# cache is deliberately NOT backfilled: with the 1s chart interval removed,
# no REST provider serves second bars — the 1s key is a live tick buffer only.
_BACKFILL_INTERVALS = {"1min"}

# Periodic cleanup of stale entries in module-level dicts
_CLEANUP_INTERVAL = 60.0  # seconds between cleanup sweeps
_FLUSH_RETENTION = 24 * 3600.0  # drop idle _last_flush entries after a day
_last_cleanup: float = 0.0


def _cleanup_stale_entries() -> None:
    """Remove entries from _last_flush and _backfill_done for previous trading dates."""
    global _last_cleanup
    now = _time.monotonic()
    if now - _last_cleanup < _CLEANUP_INTERVAL:
        return
    _last_cleanup = now

    today = current_trading_date()
    stale_keys = [k for k, v in _backfill_done.items() if v != today]
    for k in stale_keys:
        _backfill_done.pop(k, None)
        _last_flush.pop(k, None)

    # 1s-interval keys never enter _backfill_done (backfill is 1min-only), so
    # prune _last_flush by its own idle age too or it grows one entry per
    # distinct 1s-streamed instrument for the process lifetime.
    idle = [k for k, t in _last_flush.items() if now - t > _FLUSH_RETENTION]
    for k in idle:
        _last_flush.pop(k, None)



# The live feed's tiers, freshest first.
_FRESHNESS = (Tier.REALTIME, Tier.DELAYED_15M, Tier.EOD)
_SUBSCRIPTION_TIER = {"realtime": Tier.REALTIME, "delayed": Tier.DELAYED_15M}


def _least_fresh(*tiers: Optional[Tier]) -> Optional[Tier]:
    known = [t for t in tiers if t is not None]
    return max(known, key=_FRESHNESS.index) if known else None


# The tier a batch of ticks came at: one for all of them, or each bar's by
# its time (a bar missing from it came at an unknown tier).
Tiers = Union[Tier, dict[int, Tier], None]


def _tiers_of(bars: list[dict], tier: Tiers) -> dict[int, Tier]:
    if isinstance(tier, dict):
        return tier
    return {b["time"]: tier for b in bars} if tier is not None else {}


def _take_pending(cache_key: str) -> tuple[list[dict], dict[int, Tier]]:
    """The ticks pending for *cache_key*, and the tier each came at by time."""
    return _pending_bars.pop(cache_key, []), _pending_tiers.pop(cache_key, {})


def _pend_tier(cache_key: str, t: int, tier: Optional[Tier]) -> None:
    """Note the *tier* the pending bar at *t* came at (None: unknown)."""
    tiers = _pending_tiers.setdefault(cache_key, {})
    if tier is None:
        tiers.pop(t, None)
    else:
        tiers[t] = tier


def _requeue_pending(cache_key: str, bars: list[dict], tier: Tiers = None) -> None:
    """Put an unflushed batch, which came at *tier*, back at the head of the
    pending buffer.

    Ticks buffered while the batch was in flight are newer — on a shared bar
    time the buffered version wins, and so does its tier.
    """
    tiers = _tiers_of(bars, tier)
    pending = _pending_bars.get(cache_key)
    if pending:
        bars = [b for b in bars if b["time"] < pending[0]["time"]]
    for bar in bars:
        _pend_tier(cache_key, bar["time"], tiers.get(bar["time"]))
    _pending_bars[cache_key] = bars + (pending or [])


def _schedule_flush(cache_key: str) -> None:
    """One-shot delayed flush for deferred ticks (throttle window, refresh-lock
    contention). Without it a quiet symbol's last buffered bars strand in
    ``_pending_bars`` waiting for a next tick that may never come."""
    if cache_key in _scheduled_flushes:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        # No running loop (sync caller) — the bars stay pending for the next
        # tick or the connection-close flush.
        return

    async def _later() -> None:
        try:
            await asyncio.sleep(_FLUSH_INTERVAL)
        finally:
            _scheduled_flushes.pop(cache_key, None)
        bars, tier = _take_pending(cache_key)
        if bars:
            _last_flush[cache_key] = _time.monotonic()
            await _flush_to_redis(cache_key, bars, tier)

    # The dict entry doubles as the strong reference keeping the task alive.
    _scheduled_flushes[cache_key] = loop.create_task(_later())


def _cap_subscribe(
    current: set[str], symbols: list, *, user_id: Optional[str] = None
) -> list[str]:
    """Bound one subscribe frame: drop entries that are not a symbol
    (``_SYMBOL_RE``), trim the rest, and enforce the per-connection symbol
    cap."""
    valid = [
        s.strip() for s in symbols
        if isinstance(s, str)
        and len(s.strip()) <= _MAX_SYMBOL_LEN
        and _SYMBOL_RE.fullmatch(s.strip().upper())
    ]
    seen = set(current)
    budget = _MAX_WS_SYMBOLS - len(seen)
    allowed: list[str] = []
    for s in valid:
        upper = s.strip().upper()
        if upper in seen:
            allowed.append(s)  # already subscribed — no budget cost
        elif budget > 0:
            allowed.append(s)
            seen.add(upper)
            budget -= 1
    if len(allowed) < len(symbols):
        refused(
            logger, "market_data_ws.subscribe_cap",
            "WS subscribe frame capped for user %s: %d requested, %d accepted "
            "(%d not a symbol or over %d characters, %d past the cap of %d a connection)",
            user_id, len(symbols), len(allowed), len(symbols) - len(valid), _MAX_SYMBOL_LEN,
            len(valid) - len(allowed), _MAX_WS_SYMBOLS, key=user_id,
        )
    return allowed


def _cache_key_for(symbol: str, market: str, cache_interval: str) -> str:
    # Canonical Phase 3 key — the same one REST reads, so WS ticks and REST
    # backfill/refresh converge on a single series per instrument (this also
    # ends the old WS-writes-SPX / REST-reads-GSPC index split).
    return canonical_series_key(symbol, cache_interval, is_index=market == "index")


def _series_ids(symbol: str, market: str, cache_interval: str) -> tuple[str, str]:
    return series_identity(symbol, cache_interval, is_index=market == "index")


def _outbound_frame(raw_msg: str, entry: Optional[dict], cmdp: bool) -> str:
    """Per-client outbound serializer (WS role 3).

    Default (``cmdp=False``) is the legacy raw upstream passthrough —
    byte-identical. ``cmdp=True`` wraps each aggregate bar as a protocol frame
    ``{"type": "ohlcv", **entry}`` from the precomputed ``to_protocol_record``
    entry; non-aggregate messages (``entry is None``: status, keepalive, or an
    un-canonicalizable bar) pass through raw in both modes. The choice is
    per-connection, so mixed clients on one feed each get their own format.
    """
    if cmdp and entry is not None:
        return json.dumps({"type": "ohlcv", **entry})
    return raw_msg


def _tick_basis(
    held: Optional[SeriesBasis], instrument_key: str, tier: Optional[Tier] = None,
) -> SeriesBasis:
    """Live ticks as bars of the series on *held*: the live feed's declared
    treatment, the consolidated tape's scope, and the *tier* of the
    subscriptions they came on (the feed's declared tier when unknown). The
    feed states no publisher, so ticks are the series' own chain entry's, or
    the feed's own on a key that never held a series. They state what
    differs from that publisher's declaration or from the series they join:
    ticks matching both leave a series that states nothing stating nothing,
    and a delayed subscription's ticks say delayed every time, however many
    stored bars they replace, so the label never turns on how many they did."""
    ref = ref_for_key(instrument_key)
    treatment, declared = series_lineage(_WS_SOURCE, ref)
    tier = tier or declared
    source = held.source if held is not None else _WS_SOURCE
    bases = (SeriesBasis.of(source, ref), held or SeriesBasis.of(source, ref))
    # A declaration states no scope, which reads as the consolidated tape's;
    # ticks of any other scope are refused (decide), so they state none.
    said = StatedLineage(
        treatment if any(treatment != b.treatment for b in bases) else None,
        tier if any(tier != b.tier for b in bases) else None,
    )
    return SeriesBasis(source, said if any(said) else None, treatment, tier)


def _restated(basis: SeriesBasis, tail: SeriesBasis, ref) -> SeriesBasis:
    """*basis*, the REST base's, for a series whose newest bars are a cached
    tail on *tail*: the tail speaks for the series, and what it left unsaid
    resolved on its own publisher, so it states each field the base's
    publisher declares otherwise."""
    declared = SeriesBasis.of(basis.source, ref)
    said = StatedLineage(
        tail.treatment if tail.treatment != declared.treatment else None,
        tail.tier if tail.tier != declared.tier else None,
        tail.feed_scope if tail.feed_scope != declared.feed_scope else None,
    ).filled_from(basis.stated)
    return SeriesBasis.of(basis.source, ref, said if any(said) else None)


async def _backfill_from_rest(
    cache_key: str, symbol: str, market: str, cache_interval: str,
    user_id: Optional[str] = None,
) -> None:
    """Fetch historical bars via the REST data provider and merge into the WS cache.

    Called once per cache key when the first WS tick arrives with no existing
    cache.  Fetches today's data from the provider, merges with any bars
    already accumulated from WS ticks, and writes the result back.
    """
    try:
        from src.data_client import get_market_data_provider

        provider = await get_market_data_provider()
        is_index = market == "index"

        fetched = await provider.get_intraday_with_source(
            symbol=symbol,
            interval=cache_interval,
            from_date=None,
            to_date=None,
            is_index=is_index,
            user_id=user_id,
        )
        data, source, truncated = fetched
        if not data:
            return

        from src.server.services.cache.intraday_cache_service import IntradayCacheService

        svc = IntradayCacheService.get_instance()
        lock = svc._get_refresh_lock(cache_key)

        async with lock:
            cache = get_cache_client()
            instrument_key, schema = _series_ids(symbol, market, cache_interval)
            ref = ref_for_key(instrument_key)
            fill = SeriesBasis.of(source or _WS_SOURCE, ref, stated_of(fetched))
            from src.packs.finance.market_hours import current_market_phase
            phase = current_market_phase()
            # A write another worker beat is decided again on what it stored.
            for _ in range(WRITE_TRIES):
                # Re-read current WS cache (may have accumulated ticks since we started)
                raw, lineage = await read_series(cache, cache_key)
                envelope = _parse_envelope(raw) if raw else None
                ws_bars = envelope["bars"] if envelope and envelope.get("bars") else []

                held = stored_basis(envelope) if ws_bars else None
                # Merge: REST as historical base, append only cached bars newer
                # than REST's last bar. They are live ticks only on a series ticks
                # may land on, and join only a base ticks may land on, whose bars
                # they compare with; any other cached tail is another series'.
                rest_watermark = data[-1].get("time", 0)
                newer_ws = [b for b in ws_bars if b.get("time", 0) > rest_watermark]
                takes_tail = held is not None and fill.prices_like(held) and all(
                    basis.tier is not Tier.EOD and _tick_basis(basis, instrument_key).compares(basis)
                    for basis in (fill, held)
                )
                # The merged base is REST data, so it declares its real publisher
                # and delta refresh pins refills to it; a pure WS series carries
                # the WS source. Its generation moves as on any refill (decide),
                # and REST bars that move final history keep none of the cached
                # tail, which may be bars of the history they replace. A tail
                # left behind leaves a hole before the ticks that follow, which
                # the next read fetches whole (``refetch``). So is a tail
                # holding bars an earlier REST read gave past these REST bars'
                # end: only ticks after them are live, and these cannot check
                # that history.
                merged = data
                decision = decide(Kind.REFILL, envelope, lineage, data, fill, merged)
                checked = rest_watermark >= (lineage.reached or 0)
                kept = (
                    bool(newer_ws) and takes_tail and checked and decision.why is not Why.HISTORY_MOVED
                )
                if kept:
                    merged = data + newer_ws
                    decision = decide(Kind.REFILL, envelope, lineage, data, fill, merged)

                basis = SeriesBasis.of(fill.source, ref, decision.stated)
                if kept:
                    basis = _restated(basis, held, ref)
                # The ticks dropped leave a hole after the REST bars; one the
                # cached series had stays until it ends (``hole_left``).
                sessions = (
                    (clock_for(symbol, is_index, regular_only=True), cache_interval)
                    if cache_interval != "1day" and bars_regular_only(fill.publisher) else None
                )
                hole = hole_left(envelope, data, merged, sessions=sessions)
                if newer_ws and not kept:
                    hole = mark_hole(envelope, rest_watermark, newer_ws[-1]["time"], hole)
                _, written = await write_series(
                    cache, cache_key, decision, lineage,
                    lambda generation: _build_envelope(
                        merged, phase, complete=False, stored_ttl=_WS_CACHE_TTL, truncated=truncated,
                        instrument_key=instrument_key, schema=schema, revision=generation,
                        window=fetch_window(None), basis=basis, refetch=hole,
                    ),
                    _WS_CACHE_TTL, basis, fetched=data,
                )
                if written is not False:
                    break
            else:
                # Other workers' writes beat each of these: the REST history
                # may never have landed, so the next first tick asks again.
                logger.info("WS backfill for %s: other writes beat it, not done", cache_key)
                return

        _backfill_done[cache_key] = current_trading_date()
        logger.info(
            "WS backfill for %s: %d REST bars + %d WS bars → %d merged",
            cache_key, len(data), len(ws_bars), len(merged),
        )
    except asyncio.CancelledError:
        return
    except Exception:
        logger.warning("WS backfill failed for %s", cache_key, exc_info=True)
    finally:
        _backfill_in_progress.discard(cache_key)


async def _flush_to_redis(
    cache_key: str, bars: list[dict], tier: Tiers = None,
) -> None:
    """Write buffered bars to Redis, merging with existing envelope.

    *tier* is the tier of the subscriptions the ticks came on; the series
    is labelled the least fresh of the ticks that merge.
    Coordinates with ``IntradayCacheService._delta_refresh`` via a shared
    per-key ``asyncio.Lock``.  If a delta refresh is in progress the batch
    is requeued and retried after the throttle interval — returning without
    requeueing would silently drop every tick that raced the refresh.
    """
    tiers = _tiers_of(bars, tier)
    try:
        from src.server.services.cache.intraday_cache_service import IntradayCacheService

        svc = IntradayCacheService.get_instance()
        lock = svc._get_refresh_lock(cache_key)
        if lock.locked():
            _requeue_pending(cache_key, bars, tiers)
            _schedule_flush(cache_key)
            logger.debug("WS flush deferred for %s: delta refresh in progress", cache_key)
            return

        async with lock:
            cache = get_cache_client()
            # Identity is embedded in the canonical key: ohlcv:{instrument_key}:{schema}
            _, instrument_key, schema = cache_key.split(":", 2)
            # A write another worker beat is decided again on what it stored;
            # ticks that never land go back to the buffer.
            for _ in range(WRITE_TRIES):
                raw, lineage = await read_series(cache, cache_key)
                envelope = _parse_envelope(raw) if raw else None

                held = envelope if envelope and envelope.get("bars") else None
                # Ticks join the series the key holds, or held last before its
                # data key lapsed.
                joins = stored_basis(held) or lineage.last
                # Bars the generation's readers hold as final, also once the
                # data key lapsed, take no ticks.
                fresh = [b for b in bars if b["time"] > final_after(lineage)]
                if not fresh:
                    return
                ticks = _tick_basis(joins, instrument_key, _least_fresh(*(tiers.get(b["time"]) for b in fresh)))
                if held:
                    merged = list(held["bars"])
                    # Merge buffered bars into existing: update in-place or append
                    for new_bar in fresh:
                        if merged[-1]["time"] == new_bar["time"]:
                            merged[-1] = new_bar
                        elif new_bar["time"] > merged[-1]["time"]:
                            merged.append(new_bar)
                else:
                    merged = fresh
                # A series ticks do not compare with (end of day, another feed
                # scope or treatment, or naming a publisher other than its chain
                # entry, which the feed is no part of) takes none of them (decide).
                decision = decide(Kind.TICKS, envelope, lineage, fresh, ticks, merged)
                if not decision.writes:
                    return

                phase = envelope.get("market_phase", "open") if envelope else "open"
                # Lineage survives a WS update: a REST-filled series keeps its
                # publisher (delta refresh pins refills on it) and its generation,
                # even across a lapse of its data key; stamping it WS-published
                # would pin future refreshes to LangAlpha Data and mix conventions
                # silently. What it states follows the cache's one rule
                # (merged_statement): ticks holding its newest bar speak for it;
                # ticks it has already passed gave it no bar and say nothing.
                basis = SeriesBasis.of(ticks.source, ref_for_key(instrument_key), decision.stated)
                _, written = await write_series(
                    cache, cache_key, decision, lineage,
                    lambda generation: _build_envelope(
                        merged, phase, complete=False, stored_ttl=_WS_CACHE_TTL,
                        truncated=bool(held and held.get("truncated")),
                        instrument_key=instrument_key, schema=schema, revision=generation,
                        window=held.get("window") if held else None, basis=basis,
                        refetch=hole_left(held, [], merged),
                    ),
                    _WS_CACHE_TTL, basis, fetched=[],
                )
                if written is not False:
                    return
            _requeue_pending(cache_key, bars, tiers)
            _schedule_flush(cache_key)
    except asyncio.CancelledError:
        # The batch goes back to the buffer, and the cancellation on to the
        # caller, so a deadline around several flushes stops at the first.
        _requeue_pending(cache_key, bars, tiers)
        raise
    except Exception:
        logger.debug("WS cache flush failed for %s", cache_key, exc_info=True)


def _buffer_tick(
    bar: dict, market: str, cache_interval: str, entry: Optional[dict],
    user_id: Optional[str] = None, tier: Optional[Tier] = None,
) -> None:
    """Buffer a tick's canonical record in memory; schedule a flush if the
    throttle interval elapsed. *tier* is the subscription's the tick came on.

    ``entry`` is the precomputed ``to_protocol_record`` result — shared with the
    outbound serializer so the mapping runs once per tick. ``None`` means the
    symbol couldn't be canonicalized and the tick is dropped, never buffered raw.
    """
    _cleanup_stale_entries()
    if entry is None:
        return  # un-canonicalizable symbol — drop the tick, never buffer raw
    cache_key = _cache_key_for(bar["symbol"], market, cache_interval)
    new_bar = entry["record"]

    # Accumulate in pending buffer (update-in-place or append); a tick older
    # than the buffer's newest bar is dropped, and so is its tier.
    buf = _pending_bars.get(cache_key)
    if not buf:
        _pending_bars[cache_key] = [new_bar]
    elif buf[-1]["time"] == new_bar["time"]:
        buf[-1] = new_bar
    elif new_bar["time"] > buf[-1]["time"]:
        buf.append(new_bar)
    else:
        new_bar = None
    if new_bar is not None:
        _pend_tier(cache_key, new_bar["time"], tier)

    # Check if we should flush now
    now = _time.monotonic()
    last = _last_flush.get(cache_key, 0)
    if now - last < _FLUSH_INTERVAL:
        # Throttled. A delayed flush guarantees delivery even if this was the
        # symbol's last tick for a while (lull, session close).
        _schedule_flush(cache_key)
        return

    _last_flush[cache_key] = now
    bars_to_flush, flush_tiers = _take_pending(cache_key)
    if not bars_to_flush:
        return

    today = current_trading_date()
    is_first_write = (
        cache_key not in _backfill_in_progress
        and _backfill_done.get(cache_key) != today
    )

    # Mark in-progress synchronously to prevent double-backfill from rapid ticks
    if is_first_write and cache_interval in _BACKFILL_INTERVALS:
        _backfill_in_progress.add(cache_key)

    async def _do_flush():
        await _flush_to_redis(cache_key, bars_to_flush, flush_tiers)
        # On first write (cache was empty), trigger REST backfill for supported intervals
        if is_first_write and cache_interval in _BACKFILL_INTERVALS:
            await _backfill_from_rest(cache_key, bar["symbol"], market, cache_interval, user_id)

    spawn_bg_task(_do_flush())


@router.get("/ws/v1/market-data/status")
async def market_data_ws_status():
    """Lightweight probe — returns 200 when the WS proxy feature is enabled.
    Used by the frontend preflight check to avoid noisy WS handshake failures."""
    return {"enabled": True}


@router.websocket("/ws/v1/market-data/aggregates/{market}")
async def ws_market_data_proxy(
    websocket: WebSocket,
    market: str,
    interval: str = "second",
    tier: str = "realtime",
    fmt: str = Query("raw", alias="format"),
):
    """Proxy frontend WS via MarketDataFeed.

    ``?format=cmdp`` switches THIS client's outbound frames to CMDP protocol
    frames; the default is the legacy raw upstream passthrough. The Redis cache
    write is unaffected by this choice — it is always the canonical record.
    """

    if market not in _ALLOWED_MARKETS:
        await websocket.close(code=1008, reason=f"Invalid market: {market}")
        return

    # Index data is delayed-only; override any client-supplied tier
    if market == "index":
        tier = "delayed"

    if tier not in ("delayed", "realtime"):
        await websocket.close(code=1008, reason=f"Invalid tier: {tier}")
        return

    if interval not in _WS_INTERVAL_TO_CACHE:
        # Also bounds MarketDataFeed._instances — arbitrary interval strings
        # would mint unbounded, never-started feed objects.
        await websocket.close(code=1008, reason=f"Invalid interval: {interval}")
        return

    # Authenticate before accepting
    try:
        auth = await authenticate_websocket(websocket)
    except Exception:
        return  # ws_auth already closed the socket
    user_id = auth.user_id

    cache = get_cache_client()
    # The slot is released however the connection ends: a failed accept, a
    # feed that fails to start, or a close.
    async with lease_slot(
        cache.client if cache.enabled and cache.client else None,
        connections_key(user_id),
        limit=_MAX_WS_CONNECTIONS_PER_USER,
        stale_after=_SLOT_STALE_S,
    ) as slot:
        if not slot.allowed:
            refused(
                logger, "market_data_ws.connection_cap",
                "WS proxy refused: user=%s is at the connection cap of %d (closed with 1013)",
                user_id, _MAX_WS_CONNECTIONS_PER_USER, key=user_id,
            )
            await websocket.close(
                code=status.WS_1013_TRY_AGAIN_LATER, reason="Too many market data connections"
            )
            return

        await websocket.accept()
        logger.info("WS proxy opened: user=%s market=%s interval=%s tier=%s", user_id, market, interval, tier)

        _ws_labels = {"market": market, "interval": interval, "tier": tier}
        _ws_t0 = _time.monotonic()
        _disconnect_reason = "client_close"

        shared_ws = MarketDataFeed.get_instance(market=market, interval=interval, tier=tier)
        # Feeds outside DEFAULT_WS_FEEDS are minted lazily and were never started —
        # without this a valid ?interval=minute client connects and silently gets
        # zero data. start() is idempotent for already-running feeds.
        await shared_ws.start()
        consumer_id = f"ws_proxy_{uuid4().hex[:12]}"
        cache_interval = _WS_INTERVAL_TO_CACHE.get(interval)
        cmdp = fmt.lower() == "cmdp"  # per-connection outbound format
        connection_keys: set[str] = set()
        _msg_count = 0
        disconnected = asyncio.Event()

        async def on_message(raw_msg: str, bar: Optional[dict]) -> None:
            """Callback from MarketDataFeed — forward to frontend client."""
            nonlocal _msg_count
            try:
                _msg_count += 1
                if _msg_count <= 5 or _msg_count % 50 == 0:
                    logger.debug(
                        "shared→client %s (#%d): %s",
                        consumer_id, _msg_count,
                        raw_msg[:300] if isinstance(raw_msg, str) else str(raw_msg)[:300],
                    )
                # Map the bar once; both the outbound frame (cmdp clients) and the
                # Redis cache write derive from this single protocol entry.
                entry = to_protocol_record(bar, market, interval) if bar is not None else None
                await websocket.send_text(_outbound_frame(raw_msg, entry, cmdp))
                safe_add(ws_messages_sent, 1, _ws_labels)

                # Buffer tick for throttled cache write — always the canonical
                # record, independent of this client's outbound format. Gated on
                # entry: an un-canonicalizable symbol (entry None) must be dropped,
                # not raise out of _cache_key_for and tear down the connection.
                if cache_interval and bar and entry is not None:
                    key = _cache_key_for(bar["symbol"], market, cache_interval)
                    connection_keys.add(key)
                    _buffer_tick(
                        bar, market, cache_interval, entry, user_id, _SUBSCRIPTION_TIER.get(tier),
                    )
            except Exception:
                # Client likely disconnected — signal cleanup
                disconnected.set()

        # Counted from here: everything past this point ends in the finally
        # below, which takes the count back down. A feed that fails to start
        # above never raised it.
        safe_add(ws_connections_active, 1, _ws_labels)
        handle = shared_ws.register_consumer(consumer_id, on_message)
        watch_task = asyncio.ensure_future(_watch_connection(user_id, slot, auth.expires_at))
        ended: Optional[tuple[int, str, str]] = None

        async def _handle_control(msg: str) -> None:
            """One client control frame: subscribe, unsubscribe or ping."""
            try:
                parsed = json.loads(msg)
                if not isinstance(parsed, dict):
                    return  # valid JSON but not a control object — ignore
                action = parsed.get("action", "")
                symbols = parsed.get("symbols", [])
                if not isinstance(symbols, list):
                    return  # a string here would subscribe its characters
                if action == "subscribe" and symbols:
                    symbols = _cap_subscribe(handle.subscribed_symbols, symbols, user_id=user_id)
                    if symbols:
                        await handle.subscribe(symbols)
                elif action == "unsubscribe" and symbols:
                    await handle.unsubscribe([s.strip() for s in symbols if isinstance(s, str)])
                elif action == "ping":
                    await websocket.send_text(json.dumps({"type": "pong"}))
            except (json.JSONDecodeError, TypeError):
                pass

        try:
            # Read client messages (subscribe/unsubscribe) and forward through handle.
            # Race receive_text against disconnected event so we unblock immediately
            # if the on_message callback detects a send failure, and against the
            # watcher, which ends the connection with its session.
            while True:
                receive_task = asyncio.ensure_future(websocket.receive_text())
                disconnect_task = asyncio.ensure_future(disconnected.wait())
                done, pending = await asyncio.wait(
                    [receive_task, disconnect_task, watch_task],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for t in pending:
                    if t is not watch_task:
                        t.cancel()

                if watch_task in done:
                    # A watcher that failed no longer renews the slot, so the
                    # connection ends rather than run uncounted.
                    if watch_task.exception() is None:
                        ended = watch_task.result()
                        _disconnect_reason = ended[2]
                    else:
                        _watch_failed(user_id, watch_task.exception())
                        _disconnect_reason = "server_error"
                    break

                if disconnect_task in done:
                    _disconnect_reason = "server_error"
                    break

                try:
                    msg = receive_task.result()
                except WebSocketDisconnect:
                    _disconnect_reason = "client_close"
                    break
                except Exception:
                    _disconnect_reason = "server_error"
                    break

                # Parse client subscribe/unsubscribe and route through handle,
                # raced against the watcher and a failed send like the read
                # above: an upstream send or a pong that never completes must
                # not keep a connection open past its session.
                control_task = asyncio.ensure_future(_handle_control(msg))
                disconnect_task = asyncio.ensure_future(disconnected.wait())
                done, pending = await asyncio.wait(
                    [control_task, disconnect_task, watch_task],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for t in pending:
                    if t is not watch_task:
                        t.cancel()
                if watch_task in done:
                    if watch_task.exception() is None:
                        ended = watch_task.result()
                        _disconnect_reason = ended[2]
                    else:
                        _watch_failed(user_id, watch_task.exception())
                        _disconnect_reason = "server_error"
                    break
                if disconnect_task in done:
                    _disconnect_reason = "server_error"
                    break
                control_task.result()  # a failed control frame ends the loop, as before
        finally:
            watch_task.cancel()

            async def _release() -> None:
                # Unregister consumer
                await handle.close()

                # Flush remaining buffered bars
                for key in list(connection_keys):
                    bars, pending_tiers = _take_pending(key)
                    if bars:
                        await _flush_to_redis(key, bars, pending_tiers)

            # Bounded: a stuck upstream send must not hold the close.
            try:
                await asyncio.wait_for(_release(), _CLEANUP_TIMEOUT_S)
            except asyncio.TimeoutError:
                refused(
                    logger, "market_data_ws.cleanup_timeout",
                    "WS proxy clean-up timed out after %.0fs: user=%s market=%s; "
                    "bars still buffered were not written to the cache",
                    _CLEANUP_TIMEOUT_S, user_id, market, key=user_id,
                )

            try:
                if ended is not None:
                    await websocket.close(code=ended[0], reason=ended[1])
                else:
                    await websocket.close()
            except Exception:
                pass
            logger.info("WS proxy closed: user=%s market=%s", user_id, market)

            safe_add(ws_connections_active, -1, _ws_labels)
            safe_record(ws_connection_duration_seconds, _time.monotonic() - _ws_t0, _ws_labels)
            safe_add(ws_disconnects, 1, {**_ws_labels, "reason": _disconnect_reason})
