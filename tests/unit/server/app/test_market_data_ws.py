"""Unit tests for the WS proxy three-role split (CMDP Phase 1).

Roles under test:
- role 2 (cache serializer)  → ``_buffer_tick`` buffers the canonical protocol
  record (from the precomputed ``to_protocol_record`` entry) into Redis,
  independent of any client's format.
- role 3 (outbound serializer) → ``_outbound_frame`` is raw passthrough by
  default and CMDP protocol frames under ``?format=cmdp``.

Also covers the ``ws_market_data_proxy`` route guards driven through a real
Starlette ``TestClient`` websocket handshake: pre-accept auth denial, the
interval allowlist, and control-frame robustness in the client message loop.
"""

import asyncio
import json
import time as _time
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import FastAPI, WebSocketException, status
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from src.server.app import market_data_ws as mod
from src.server.auth.jwt_bearer import AuthInfo
from tests.unit.server.services.fenced_store import FencedStore

_AM_FRAME = (
    '{"ev":"AM","sym":"AAPL","o":100.0,"h":101.0,"l":99.5,"c":100.5,'
    '"v":1200,"s":1782000000000,"e":1782000060000}'
)
_PARSED = {
    "symbol": "AAPL", "time": 1782000000000, "open": 100.0,
    "high": 101.0, "low": 99.5, "close": 100.5, "volume": 1200,
}
_STATUS_MSG = '{"type":"status","status":"connected"}'
# What ``authenticate_websocket`` returns for a socket the route admits.
_USER = AuthInfo(user_id="u1")


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


def _guard_lines(caplog, guard: str) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith(f"[guard:{guard}]")
    ]


# ---------------------------------------------------------------------------
# role 2 — cache serializer (Redis buffer shape)
# ---------------------------------------------------------------------------


class TestCacheSerializer:
    def test_buffer_tick_writes_protocol_record(self):
        """The buffered value is the protocol record from the precomputed entry,
        regardless of client format. Hold the throttle so the tick stays in the
        pending buffer and no flush task is scheduled (keeps the test
        event-loop-free)."""
        key = mod._cache_key_for("AAPL", "stock", "1min")
        entry = mod.to_protocol_record(_PARSED, "stock", "second")
        mod._pending_bars.pop(key, None)
        # last flush "in the future" → now - last < interval → throttled hold
        mod._last_flush[key] = _time.monotonic() + 100.0
        try:
            mod._buffer_tick(_PARSED, "stock", "1min", entry)
            buffered = mod._pending_bars[key]
            assert len(buffered) == 1
            record = buffered[0]
            assert record["ts_event"] == 1782000000000
            assert record["time"] == 1782000000000  # legacy alias for merge/REST readers
            assert record["is_final"] is False
            assert record["close"] == 100.5
            # It's the flat record — NOT the wrapping entry, so existing envelope
            # readers (which key off top-level `time`/OHLCV) keep working.
            assert "symbol" not in record
            assert "instrument_key" not in record
            assert "record" not in record
        finally:
            mod._pending_bars.pop(key, None)
            mod._last_flush.pop(key, None)

    def test_buffer_tick_index_symbol(self):
        parsed = {**_PARSED, "symbol": "I:SPX", "volume": 0}
        entry = mod.to_protocol_record(parsed, "index", "second")
        key = mod._cache_key_for("I:SPX", "index", "1min")
        mod._pending_bars.pop(key, None)
        mod._last_flush[key] = _time.monotonic() + 100.0
        try:
            mod._buffer_tick(parsed, "index", "1min", entry)
            record = mod._pending_bars[key][0]
            assert record["ts_event"] == 1782000000000
            assert record["is_final"] is False
        finally:
            mod._pending_bars.pop(key, None)
            mod._last_flush.pop(key, None)

    def test_buffer_tick_drops_when_entry_none(self):
        """A None entry (un-canonicalizable symbol) is dropped, never buffered."""
        key = mod._cache_key_for("AAPL", "stock", "1min")
        mod._pending_bars.pop(key, None)
        mod._last_flush[key] = _time.monotonic() + 100.0
        try:
            mod._buffer_tick(_PARSED, "stock", "1min", None)
            assert key not in mod._pending_bars
        finally:
            mod._pending_bars.pop(key, None)
            mod._last_flush.pop(key, None)


# ---------------------------------------------------------------------------
# role 3 — per-client outbound serializer
# ---------------------------------------------------------------------------


class TestOutboundFrame:
    def test_default_is_raw_passthrough_byte_identical(self):
        entry = mod.to_protocol_record(_PARSED, "stock", "second")
        assert entry is not None  # sanity: this bar IS mappable
        out = mod._outbound_frame(_AM_FRAME, entry, cmdp=False)
        assert out == _AM_FRAME  # unchanged, exactly the upstream string

    def test_cmdp_wraps_aggregate_as_protocol_frame(self):
        entry = mod.to_protocol_record(_PARSED, "stock", "second")
        out = mod._outbound_frame(_AM_FRAME, entry, cmdp=True)
        frame = json.loads(out)
        assert frame["type"] == "ohlcv"
        assert frame["instrument_key"] == "AAPL.XNAS"
        assert frame["schema"] == "ohlcv-1s"
        assert frame["record"]["ts_event"] == 1782000000000
        assert frame["record"]["is_final"] is False

    def test_non_aggregate_passthrough_in_both_modes(self):
        # entry is None for non-aggregate upstream messages (status/keepalive)
        assert mod._outbound_frame(_STATUS_MSG, None, cmdp=False) == _STATUS_MSG
        assert mod._outbound_frame(_STATUS_MSG, None, cmdp=True) == _STATUS_MSG

    def test_cmdp_index_frame(self):
        parsed = {**_PARSED, "symbol": "I:SPX", "volume": 0}
        entry = mod.to_protocol_record(parsed, "index", "second")
        out = mod._outbound_frame('{"ev":"AM","sym":"I:SPX"}', entry, cmdp=True)
        frame = json.loads(out)
        assert frame["instrument_key"] == "SPX.INDEX"
        assert frame["type"] == "ohlcv"


# ---------------------------------------------------------------------------
# ws_market_data_proxy route — auth denial, interval allowlist, control frames
# ---------------------------------------------------------------------------


class _FakeHandle:
    """Stand-in FeedSubscription with observable async methods."""

    def __init__(self):
        self.subscribe = AsyncMock()
        self.unsubscribe = AsyncMock()
        self.close = AsyncMock()
        self.subscribed_symbols: set[str] = set()  # read by the subscribe cap


class _FakeFeed:
    """Stand-in MarketDataFeed instance — never emits, only records wiring."""

    def __init__(self):
        self.start = AsyncMock()
        self.handle = _FakeHandle()

    def register_consumer(self, consumer_id, callback):
        return self.handle


def _ws_app() -> TestClient:
    app = FastAPI()
    app.include_router(mod.router)
    return TestClient(app)


class TestWsRouteAuthDenied:
    """When ``authenticate_websocket`` rejects (before accept), the route bails
    out and never touches ``MarketDataFeed`` — so no consumer is registered."""

    def test_auth_failure_returns_without_registering_consumer(self, monkeypatch):
        async def _deny(ws):
            # ws_auth closes the socket then raises; the route relies on that.
            await ws.close(
                code=status.WS_1008_POLICY_VIOLATION, reason="Invalid or expired token"
            )
            raise WebSocketException(
                code=status.WS_1008_POLICY_VIOLATION, reason="Invalid or expired token"
            )

        monkeypatch.setattr(mod, "authenticate_websocket", AsyncMock(side_effect=_deny))
        get_instance = Mock()
        monkeypatch.setattr(mod.MarketDataFeed, "get_instance", get_instance)

        client = _ws_app()
        with pytest.raises(WebSocketDisconnect) as exc:
            with client.websocket_connect(
                "/ws/v1/market-data/aggregates/stock?interval=second"
            ):
                pass
        assert exc.value.code == status.WS_1008_POLICY_VIOLATION
        # The load-bearing regression: the feed is never reached, so nothing is
        # started and no consumer is ever registered on the auth-denied path.
        get_instance.assert_not_called()


class TestWsIntervalAllowlist:
    """An interval outside ``_WS_INTERVAL_TO_CACHE`` is rejected with 1008
    before the feed is minted (bounds ``MarketDataFeed._instances`)."""

    def test_unknown_interval_closes_1008_before_get_instance(self, monkeypatch):
        # Auth would pass — the interval guard runs first, so it never matters.
        monkeypatch.setattr(mod, "authenticate_websocket", AsyncMock(return_value=_USER))
        get_instance = Mock()
        monkeypatch.setattr(mod.MarketDataFeed, "get_instance", get_instance)

        client = _ws_app()
        with pytest.raises(WebSocketDisconnect) as exc:
            with client.websocket_connect(
                "/ws/v1/market-data/aggregates/stock?interval=hour"
            ):
                pass
        assert exc.value.code == 1008
        get_instance.assert_not_called()

    def test_allowed_interval_reaches_get_instance(self, monkeypatch):
        """Control: a whitelisted interval accepts and does mint the feed —
        proving the 1008 above is the interval guard, not a blanket refusal."""
        monkeypatch.setattr(mod, "authenticate_websocket", AsyncMock(return_value=_USER))
        feed = _FakeFeed()
        monkeypatch.setattr(mod.MarketDataFeed, "get_instance", Mock(return_value=feed))

        client = _ws_app()
        with client.websocket_connect(
            "/ws/v1/market-data/aggregates/stock?interval=minute"
        ) as ws:
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}
        feed.start.assert_awaited()


class _TickingFeed(_FakeFeed):
    """A feed that sends one bar to each consumer that subscribes."""

    def register_consumer(self, consumer_id, callback):
        async def send_bar(symbols):
            await callback(_AM_FRAME, _PARSED)

        self.handle.subscribe = AsyncMock(side_effect=send_bar)
        return self.handle


class TestWsTickCaching:
    """Minute ticks go to the cache; second ticks only to the client. A second
    series has no reader, and each flush rewrites it whole."""

    @pytest.mark.parametrize("fmt", ["raw", "cmdp"])
    @pytest.mark.parametrize("interval, cached", [("second", []), ("minute", ["1min"])])
    def test_only_a_minute_feed_writes_the_cache(self, monkeypatch, interval, cached, fmt):
        monkeypatch.setattr(mod, "authenticate_websocket", AsyncMock(return_value=_USER))
        monkeypatch.setattr(mod.MarketDataFeed, "get_instance", Mock(return_value=_TickingFeed()))
        buffered = Mock()
        monkeypatch.setattr(mod, "_buffer_tick", buffered)

        with _ws_app().websocket_connect(
            f"/ws/v1/market-data/aggregates/stock?interval={interval}&format={fmt}"
        ) as ws:
            ws.send_json({"action": "subscribe", "symbols": ["AAPL"]})
            frame = ws.receive_json()
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}

        if fmt == "raw":
            assert frame == json.loads(_AM_FRAME)
        else:
            assert (frame["instrument_key"], frame["record"]["close"]) == ("AAPL.XNAS", 100.5)
        assert [call.args[2] for call in buffered.call_args_list] == cached


class TestWsControlFrames:
    """Client message loop shrugs off malformed control frames and keeps
    serving — a following valid subscribe still routes through the handle."""

    def _connect(self, monkeypatch):
        monkeypatch.setattr(mod, "authenticate_websocket", AsyncMock(return_value=_USER))
        feed = _FakeFeed()
        monkeypatch.setattr(mod.MarketDataFeed, "get_instance", Mock(return_value=feed))
        client = _ws_app()
        ws = client.websocket_connect(
            "/ws/v1/market-data/aggregates/stock?interval=second"
        )
        return feed, ws

    def test_non_object_json_frames_ignored_then_valid_subscribe_works(self, monkeypatch):
        feed, ws_ctx = self._connect(monkeypatch)
        with ws_ctx as ws:
            # Valid JSON but not a control object — a list and a bare string.
            ws.send_json([1, 2])
            ws.send_json("AAPL")
            # A genuine subscribe after the junk must still be honored.
            ws.send_json({"action": "subscribe", "symbols": ["AAPL"]})
            # ping/pong is the loop's in-order barrier: once the pong lands,
            # every earlier frame has already been processed.
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}
        feed.handle.subscribe.assert_awaited_once_with(["AAPL"])

    def test_string_symbols_are_not_subscribed_char_by_char(self, monkeypatch):
        feed, ws_ctx = self._connect(monkeypatch)
        with ws_ctx as ws:
            # symbols is a string, not a list — must be dropped, never expanded
            # into per-character subscriptions ("A", "A", "P", "L").
            ws.send_json({"action": "subscribe", "symbols": "AAPL"})
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}
            feed.handle.subscribe.assert_not_awaited()
            # And the loop is still alive: a well-formed list subscribe works.
            ws.send_json({"action": "subscribe", "symbols": ["AAPL"]})
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}
        feed.handle.subscribe.assert_awaited_once_with(["AAPL"])

    def test_an_unsubscribe_names_the_symbols_as_the_subscribe_stored_them(self, monkeypatch):
        """A subscribe is stored trimmed, so an unsubscribe with the same
        padded string must undo it."""
        feed, ws_ctx = self._connect(monkeypatch)
        with ws_ctx as ws:
            ws.send_json({"action": "subscribe", "symbols": ["  aapl "]})
            ws.send_json({"action": "unsubscribe", "symbols": ["  aapl ", 7]})
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}
        feed.handle.subscribe.assert_awaited_once_with(["aapl"])
        feed.handle.unsubscribe.assert_awaited_once_with(["aapl"])


# ---------------------------------------------------------------------------
# cache flush resilience — requeue, delayed flush, lineage, subscribe cap
# ---------------------------------------------------------------------------


def _flush_bar(t: int, close: float = 100.0) -> dict:
    return {
        "symbol": "AAPL", "time": t, "open": close,
        "high": close, "low": close, "close": close, "volume": 10,
    }


class _FlushStubCache(FencedStore):
    def __init__(self, store=None):
        self.store = dict(store or {})
        # Each envelope was written at its generation.
        for key, value in list(self.store.items()):
            revision = (value.get("header") or {}).get("revision") if isinstance(value, dict) else None
            if revision:
                self.store[f"series-gen:{key}"] = revision
        self.sets: list[tuple[str, dict, int | None]] = []

    def written(self, key):
        """The envelope last written under *key*, parsed."""
        return mod._parse_envelope([value for k, value, _ in self.sets if k == key][-1])

    async def get(self, key):
        return self.store.get(key)

    async def set(self, key, value, ttl=None):
        self.sets.append((key, value, ttl))
        self.store[key] = value


class TestRequeuePending:
    def test_requeue_into_empty_buffer(self):
        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        mod._pending_bars.pop(key, None)
        batch = [_flush_bar(1000), _flush_bar(2000)]
        mod._requeue_pending(key, batch)
        assert mod._pending_bars.pop(key) == batch

    def test_requeue_prepends_and_buffered_version_wins_shared_time(self):
        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        mod._pending_bars[key] = [_flush_bar(2000, close=201.0), _flush_bar(3000)]
        mod._requeue_pending(key, [_flush_bar(1000), _flush_bar(2000, close=200.0)])
        merged = mod._pending_bars.pop(key)
        assert [b["time"] for b in merged] == [1000, 2000, 3000]
        assert merged[1]["close"] == 201.0  # ticks buffered after the pop are newer


class TestPendingTier:
    """A batch's tier is the least fresh of the ticks it holds, not of every
    tick that reached the buffer."""

    _KEY = "ohlcv:AAPL.XNAS:ohlcv-1m"

    def _buffer(self, t, tier):
        bar = _flush_bar(t)
        mod._last_flush[self._KEY] = _time.monotonic()  # throttled: it stays pending
        mod._buffer_tick(bar, "stock", "1min", {"record": bar}, tier=tier)

    def test_an_older_delayed_tick_the_buffer_drops_leaves_its_tier(self):
        from market_protocol.enums import Tier

        mod._take_pending(self._KEY)
        self._buffer(2000, Tier.REALTIME)
        self._buffer(1000, Tier.DELAYED_15M)

        bars, tiers = mod._take_pending(self._KEY)
        tier = mod._least_fresh(*tiers.values())
        mod._last_flush.pop(self._KEY, None)
        assert ([b["time"] for b in bars], tier) == ([2000], Tier.REALTIME)

    def test_a_requeued_delayed_batch_the_buffer_overtook_leaves_its_tier(self):
        from market_protocol.enums import Tier

        mod._take_pending(self._KEY)
        self._buffer(2000, Tier.REALTIME)
        mod._requeue_pending(self._KEY, [_flush_bar(2000, close=99.0)], Tier.DELAYED_15M)

        bars, tiers = mod._take_pending(self._KEY)
        tier = mod._least_fresh(*tiers.values())
        mod._last_flush.pop(self._KEY, None)
        assert ([b["close"] for b in bars], tier) == ([100.0], Tier.REALTIME)

    def test_a_delayed_tick_that_stays_keeps_the_batch_delayed(self):
        from market_protocol.enums import Tier

        mod._take_pending(self._KEY)
        self._buffer(1000, Tier.DELAYED_15M)
        self._buffer(2000, Tier.REALTIME)

        bars, tiers = mod._take_pending(self._KEY)
        tier = mod._least_fresh(*tiers.values())
        mod._last_flush.pop(self._KEY, None)
        assert ([b["time"] for b in bars], tier) == ([1000, 2000], Tier.DELAYED_15M)


class TestFlushResilience:
    @pytest.mark.asyncio
    async def test_lock_held_requeues_batch_and_schedules_retry(self, monkeypatch):
        """A delta refresh holding the shared lock must not cost the popped
        batch — the old early-return silently dropped every racing tick."""
        from src.server.services.cache.intraday_cache_service import IntradayCacheService

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        mod._pending_bars.pop(key, None)
        mod._scheduled_flushes.pop(key, None)

        lock = asyncio.Lock()
        await lock.acquire()
        svc = Mock()
        svc._get_refresh_lock = Mock(return_value=lock)
        monkeypatch.setattr(IntradayCacheService, "get_instance", Mock(return_value=svc))

        batch = [_flush_bar(1000)]
        try:
            await mod._flush_to_redis(key, batch)
            assert mod._pending_bars.get(key) == batch  # requeued, not dropped
            task = mod._scheduled_flushes.get(key)
            assert task is not None  # retry scheduled
        finally:
            lock.release()
            task = mod._scheduled_flushes.pop(key, None)
            if task:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            mod._pending_bars.pop(key, None)

    @pytest.mark.asyncio
    async def test_a_flush_cut_short_requeues_its_batch_and_stops_its_caller(self, monkeypatch):
        """A deadline around several flushes (the connection's clean-up) ends
        at the first one it interrupts, and that batch stays buffered."""
        from src.server.services.cache.intraday_cache_service import IntradayCacheService

        first, second = "ohlcv:AAPL.XNAS:ohlcv-1m", "ohlcv:MSFT.XNAS:ohlcv-1m"
        read: list[str] = []

        class _SlowCache(_FlushStubCache):
            async def mget(self, keys):
                read.append(keys[0])
                await asyncio.sleep(0.5)
                return [None] * len(keys)

        monkeypatch.setattr(mod, "get_cache_client", lambda: _SlowCache())
        svc = Mock()
        svc._get_refresh_lock = Mock(side_effect=lambda _key: asyncio.Lock())
        monkeypatch.setattr(IntradayCacheService, "get_instance", Mock(return_value=svc))
        batch = [_flush_bar(1000)]
        for key in (first, second):
            mod._pending_bars.pop(key, None)

        async def release():
            await mod._flush_to_redis(first, batch)
            await mod._flush_to_redis(second, [_flush_bar(1000)])

        try:
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(release(), 0.05)
            assert read == [first]
            assert mod._pending_bars.get(first) == batch
        finally:
            for key in (first, second):
                mod._pending_bars.pop(key, None)

    @pytest.mark.asyncio
    async def test_flush_preserves_rest_lineage(self, monkeypatch):
        """A WS tick over a REST-filled envelope keeps the REST publisher and
        revision — stamping it LangAlpha Data would pin future delta refreshes to
        the wrong provider."""
        from src.server.services.cache.intraday_cache_service import IntradayCacheService

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        existing = mod._build_envelope(
            [_flush_bar(1000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m", publisher="fmp", revision=3,
        )
        cache = _FlushStubCache({key: existing})
        monkeypatch.setattr(mod, "get_cache_client", lambda: cache)
        svc = Mock()
        svc._get_refresh_lock = Mock(return_value=asyncio.Lock())
        monkeypatch.setattr(IntradayCacheService, "get_instance", Mock(return_value=svc))

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)])

        written = cache.written(key)
        assert written["header"]["publisher"] == "fmp"
        assert written["header"]["revision"] == 3
        assert [b["time"] for b in written["bars"]] == [1000, 2000]

    @pytest.mark.asyncio
    async def test_flush_without_prior_envelope_is_ws_published(self, monkeypatch):
        from src.server.services.cache.intraday_cache_service import IntradayCacheService

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache()
        monkeypatch.setattr(mod, "get_cache_client", lambda: cache)
        svc = Mock()
        svc._get_refresh_lock = Mock(return_value=asyncio.Lock())
        monkeypatch.setattr(IntradayCacheService, "get_instance", Mock(return_value=svc))

        await mod._flush_to_redis(key, [_flush_bar(1000)])

        written = cache.written(key)
        assert written["header"]["publisher"] == mod._WS_SOURCE
        assert written["header"]["revision"] == 0

    @pytest.mark.asyncio
    async def test_throttled_tick_gets_delayed_flush(self, monkeypatch):
        """A tick inside the throttle window must still reach Redis via the
        one-shot delayed flush — a quiet symbol gets no next tick to carry it."""
        key = mod._cache_key_for("AAPL", "stock", "1min")
        mod._pending_bars.pop(key, None)
        mod._scheduled_flushes.pop(key, None)
        monkeypatch.setattr(mod, "_FLUSH_INTERVAL", 0.01)
        mod._last_flush[key] = _time.monotonic()  # hold the throttle

        flushed = asyncio.Event()
        calls: list[tuple[str, list]] = []

        async def fake_flush(cache_key, bars, tier=None):
            calls.append((cache_key, bars))
            flushed.set()

        monkeypatch.setattr(mod, "_flush_to_redis", fake_flush)

        entry = mod.to_protocol_record(_PARSED, "stock", "second")
        try:
            mod._buffer_tick(_PARSED, "stock", "1min", entry)
            assert key in mod._scheduled_flushes
            await asyncio.wait_for(flushed.wait(), timeout=1.0)
            assert calls[0][0] == key and len(calls[0][1]) == 1
            assert key not in mod._pending_bars  # delivered, not stranded
        finally:
            mod._pending_bars.pop(key, None)
            mod._last_flush.pop(key, None)
            task = mod._scheduled_flushes.pop(key, None)
            if task:
                task.cancel()


class TestCapSubscribe:
    def test_malformed_and_oversize_entries_dropped(self):
        out = mod._cap_subscribe(set(), ["AAPL", 42, "", "X" * 25, None])
        assert out == ["AAPL"]

    def test_per_connection_budget_enforced(self, monkeypatch, caplog):
        monkeypatch.setattr(mod, "_MAX_WS_SYMBOLS", 3)
        out = mod._cap_subscribe({"A", "B"}, ["C", "D", "*"], user_id="u1")
        assert out == ["C"]
        (line,) = _guard_lines(caplog, "market_data_ws.subscribe_cap")
        assert "u1" in line and "1 not a symbol" in line and "1 past the cap of 3" in line
        # A user sending more such frames is not logged frame by frame.
        mod._cap_subscribe({"A", "B"}, ["C", "D"], user_id="u1")
        assert len(_guard_lines(caplog, "market_data_ws.subscribe_cap")) == 1

    def test_already_subscribed_symbols_cost_no_budget(self, monkeypatch):
        monkeypatch.setattr(mod, "_MAX_WS_SYMBOLS", 2)
        out = mod._cap_subscribe({"A", "B"}, ["a", "C"])
        assert out == ["a"]  # a re-subscribe passes at cap; the new symbol drops

    @pytest.mark.parametrize(
        "symbol",
        [
            "AAPL", "aapl", "BRK.B", "BRK-B", "0700.HK", "600519.SS", "M&M.NS",
            "AAPL.XNAS", "SPX.INDEX", "BTC-USD.CRYPTO", "EUR-USD.FX",
            "ES=F", "EURUSD=X", "^GSPC", "^N225", "I:SPX", "X:BTCUSD",
        ],
    )
    def test_product_spellings_are_admitted(self, symbol):
        assert mod._cap_subscribe(set(), [symbol]) == [symbol]

    @pytest.mark.parametrize(
        "symbol",
        [
            "*",  # the upstream's every-symbol subscription
            "AAPL,A.*",  # a second channel in the upstream's comma-joined list
            "A.*", "AAPL TSLA", "../AAPL", "AAPL/B", "AAPL?x=1", "%41APL",
            "AAPL.", ".AAPL", "A..B", "^", "^^GSPC", "I:", "AA\nPL", "АAPL",
        ],
    )
    def test_junk_is_refused(self, symbol):
        assert mod._cap_subscribe(set(), [symbol]) == []

    def test_surrounding_whitespace_never_reaches_the_feed(self):
        assert mod._cap_subscribe(set(), ["  AAPL ", "TSLA\n"]) == ["AAPL", "TSLA"]


# ---------------------------------------------------------------------------
# per-user connection cap and session watch
# ---------------------------------------------------------------------------


class _Pipeline:
    def __init__(self, redis):
        self._redis, self._ops = redis, []

    def zremrangebyscore(self, key, lo, hi):
        self._ops.append(("rem", key, hi))
        return self

    def zadd(self, key, mapping, xx=False):
        self._ops.append(("add", key, mapping))
        return self

    def zcard(self, key):
        self._ops.append(("card", key))
        return self

    def expire(self, key, ttl, nx=False, gt=False):
        self._ops.append(("expire", key))
        return self

    async def execute(self):
        out = []
        for op in self._ops:
            members = self._redis.zsets.setdefault(op[1], {})
            if op[0] == "rem":
                for m in [m for m, s in members.items() if s <= op[2]]:
                    del members[m]
                out.append(0)
            elif op[0] == "add":
                members.update(op[2])
                out.append(len(op[2]))
            elif op[0] == "card":
                out.append(len(members))
            else:
                out.append(True)
        return out


class _Redis:
    def __init__(self, down: bool = False):
        self.zsets: dict[str, dict[str, float]] = {}
        self.down = down

    def pipeline(self):
        if self.down:
            raise ConnectionError("redis is down")
        return _Pipeline(self)

    async def zrem(self, key, member):
        self.zsets.get(key, {}).pop(member, None)


class _Cache:
    def __init__(self, client):
        self.client, self.enabled = client, True


class TestConnectionCap:
    URL = "/ws/v1/market-data/aggregates/stock?interval=second"

    def _setup(self, monkeypatch, redis: _Redis, cap: int = 1):
        monkeypatch.setattr(mod, "authenticate_websocket", AsyncMock(return_value=_USER))
        monkeypatch.setattr(mod, "get_cache_client", lambda: _Cache(redis))
        monkeypatch.setattr(mod, "_MAX_WS_CONNECTIONS_PER_USER", cap)
        get_instance = Mock(return_value=_FakeFeed())
        monkeypatch.setattr(mod.MarketDataFeed, "get_instance", get_instance)
        return get_instance

    def test_a_connection_over_the_cap_is_refused_before_the_feed(self, monkeypatch, caplog):
        redis = _Redis()
        get_instance = self._setup(monkeypatch, redis, cap=1)
        client = _ws_app()
        with client.websocket_connect(self.URL) as first:
            first.send_json({"action": "ping"})
            assert first.receive_json() == {"type": "pong"}
            with pytest.raises(WebSocketDisconnect) as exc:
                with client.websocket_connect(self.URL):
                    pass
            assert exc.value.code == status.WS_1013_TRY_AGAIN_LATER
            assert get_instance.call_count == 1
            assert len(redis.zsets[mod.connections_key("u1")]) == 1
        (line,) = _guard_lines(caplog, "market_data_ws.connection_cap")
        assert "user=u1" in line

    def test_a_closed_connection_frees_its_slot(self, monkeypatch):
        redis = _Redis()
        self._setup(monkeypatch, redis, cap=1)
        client = _ws_app()
        for _ in range(2):  # the second fits only if the first was released
            with client.websocket_connect(self.URL) as ws:
                ws.send_json({"action": "ping"})
                assert ws.receive_json() == {"type": "pong"}
        assert redis.zsets[mod.connections_key("u1")] == {}

    def test_a_slot_whose_holder_stopped_renewing_is_reaped(self, monkeypatch):
        redis = _Redis()
        self._setup(monkeypatch, redis, cap=1)
        # A slot left by a worker that died long ago.
        redis.zsets[mod.connections_key("u1")] = {"dead": _time.time() - mod._SLOT_STALE_S - 1}
        client = _ws_app()
        with client.websocket_connect(self.URL) as ws:
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}

    def test_redis_down_fails_open(self, monkeypatch):
        self._setup(monkeypatch, _Redis(down=True), cap=0)
        client = _ws_app()
        with client.websocket_connect(self.URL) as ws:
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}

    def test_a_feed_that_fails_to_start_frees_its_slot(self, monkeypatch):
        redis = _Redis()
        get_instance = self._setup(monkeypatch, redis, cap=1)
        get_instance.return_value.start.side_effect = RuntimeError("upstream down")
        client = _ws_app()
        with pytest.raises(RuntimeError):
            with client.websocket_connect(self.URL):
                pass
        assert redis.zsets[mod.connections_key("u1")] == {}


class TestSessionWatch:
    def _setup(self, monkeypatch, admit=None, expires_in: float = 3600):
        session = AuthInfo(user_id="u1", expires_at=_time.time() + expires_in)
        monkeypatch.setattr(mod, "authenticate_websocket", AsyncMock(return_value=session))
        monkeypatch.setattr(mod.MarketDataFeed, "get_instance", Mock(return_value=_FakeFeed()))
        monkeypatch.setattr(mod, "_WATCH_S", 0.05)
        monkeypatch.setattr(mod, "admit", admit or AsyncMock())

    def test_the_connection_ends_when_its_token_expires(self, monkeypatch):
        self._setup(monkeypatch, expires_in=1)
        client = _ws_app()
        with client.websocket_connect(
            "/ws/v1/market-data/aggregates/stock?interval=second"
        ) as ws:
            with pytest.raises(WebSocketDisconnect) as exc:
                ws.receive_json()
        # Not 1008: the client reconnects with a fresh token.
        assert exc.value.code == mod._CLOSE_SESSION_EXPIRED

    def test_a_suspended_account_is_disconnected(self, monkeypatch, caplog):
        from src.server.services.account import AccountSuspended

        suspended = AccountSuspended(status_code=403, detail={"message": "suspended"})
        admit = AsyncMock(side_effect=[None, suspended])
        self._setup(monkeypatch, admit)
        client = _ws_app()
        with client.websocket_connect(
            "/ws/v1/market-data/aggregates/stock?interval=second"
        ) as ws:
            with pytest.raises(WebSocketDisconnect) as exc:
                ws.receive_json()
        assert exc.value.code == status.WS_1008_POLICY_VIOLATION
        assert admit.await_count == 2
        (line,) = _guard_lines(caplog, "market_data_ws.account_suspended")
        assert "u1" in line

    def test_a_failed_account_read_keeps_the_connection(self, monkeypatch, caplog):
        admit = AsyncMock(side_effect=RuntimeError("auth service down"))
        self._setup(monkeypatch, admit)
        client = _ws_app()
        with client.websocket_connect(
            "/ws/v1/market-data/aggregates/stock?interval=second"
        ) as ws:
            _time.sleep(0.2)
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}
        assert admit.await_count >= 2
        # Once a minute, however many ticks failed.
        (line,) = _guard_lines(caplog, "market_data_ws.account_check_failed")
        assert "RuntimeError" in line and "auth service down" not in line

    def test_the_local_identity_is_never_rechecked(self, monkeypatch):
        admit = AsyncMock()
        self._setup(monkeypatch, admit)
        monkeypatch.setattr(
            mod, "authenticate_websocket", AsyncMock(return_value=AuthInfo(user_id="u1"))
        )
        client = _ws_app()
        with client.websocket_connect(
            "/ws/v1/market-data/aggregates/stock?interval=second"
        ) as ws:
            _time.sleep(0.2)
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"type": "pong"}
        admit.assert_not_awaited()


class _FakeSocket:
    """A WebSocket stand-in that delivers one frame, then stays quiet until
    cancelled, and records how the route closed it."""

    def __init__(self, frame: str, *, pong_hangs: bool = False):
        self._frames = [frame]
        self._pong_hangs = pong_hangs
        self.closed: tuple[int, str] | None = None

    async def accept(self):
        pass

    async def receive_text(self):
        if self._frames:
            return self._frames.pop()
        await asyncio.Event().wait()

    async def send_text(self, text):
        if self._pong_hangs and "pong" in text:
            await asyncio.Event().wait()

    async def close(self, code=1000, reason=""):
        self.closed = (code, reason)


class TestControlFrameAgainstTheSession:
    """The session ending cuts short a control operation that is stuck."""

    BOUND_S = 3.0

    async def _run(self, monkeypatch, socket, handle=None):
        redis = _Redis()
        feed = _FakeFeed()
        if handle is not None:
            feed.handle = handle
        session = AuthInfo(user_id="u1", expires_at=_time.time() + 0.3)
        monkeypatch.setattr(mod, "authenticate_websocket", AsyncMock(return_value=session))
        monkeypatch.setattr(mod, "get_cache_client", lambda: _Cache(redis))
        monkeypatch.setattr(mod.MarketDataFeed, "get_instance", Mock(return_value=feed))
        monkeypatch.setattr(mod, "_WATCH_S", 0.05)
        monkeypatch.setattr(mod, "admit", AsyncMock())
        await asyncio.wait_for(
            mod.ws_market_data_proxy(socket, "stock", "second", "realtime", "raw"),
            self.BOUND_S,
        )
        assert redis.zsets[mod.connections_key("u1")] == {}
        return feed

    @pytest.mark.asyncio
    async def test_a_subscribe_that_never_returns_does_not_hold_an_expired_session(self, monkeypatch):
        handle = _FakeHandle()

        async def never(symbols):
            await asyncio.Event().wait()

        handle.subscribe = AsyncMock(side_effect=never)
        socket = _FakeSocket('{"action": "subscribe", "symbols": ["AAPL"]}')
        await self._run(monkeypatch, socket, handle)
        assert socket.closed == (mod._CLOSE_SESSION_EXPIRED, "Session expired")
        handle.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_pong_that_never_sends_does_not_hold_an_expired_session(self, monkeypatch):
        socket = _FakeSocket('{"action": "ping"}', pong_hangs=True)
        await self._run(monkeypatch, socket)
        assert socket.closed == (mod._CLOSE_SESSION_EXPIRED, "Session expired")

    @pytest.mark.asyncio
    async def test_a_close_that_never_returns_does_not_hold_the_connection_open(self, monkeypatch, caplog):
        monkeypatch.setattr(mod, "_CLEANUP_TIMEOUT_S", 0.2)
        handle = _FakeHandle()

        async def never():
            await asyncio.Event().wait()

        handle.close = AsyncMock(side_effect=never)
        socket = _FakeSocket('{"action": "ping"}')
        await self._run(monkeypatch, socket, handle)
        assert socket.closed == (mod._CLOSE_SESSION_EXPIRED, "Session expired")
        assert _guard_lines(caplog, "market_data_ws.cleanup_timeout")

    @pytest.mark.asyncio
    async def test_a_watcher_that_fails_ends_the_connection_loudly(self, monkeypatch, caplog):
        async def broken(user_id, slot, expires_at):
            raise RuntimeError("renew blew up")

        monkeypatch.setattr(mod, "_watch_connection", broken)
        socket = _FakeSocket('{"action": "ping"}')
        await self._run(monkeypatch, socket)
        assert socket.closed == (1000, "")
        (line,) = _guard_lines(caplog, "market_data_ws.watch_failed")
        assert "u1" in line and "RuntimeError" in line
