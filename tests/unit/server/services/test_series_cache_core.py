"""Unit tests for the OHLCV series-cache core helpers.

Covers ``is_live_window`` — the "may this window still grow?" TTL gate. The
guard compares *to_date* against the western-most plausible venue-local date
(UTC minus 12h), NOT the server's ``date.today()``. On a UTC host that matters:
at 00:30 UTC an ET trading window is still "today" in New York (20:30 the prior
day), so the window must read live. A naive ``date.today()`` on UTC would flip
it historical at 00:00 UTC and freeze the live evening session.
"""

import datetime as dt

import pytest

from src.server.services.cache import _series_cache_core as mod
from src.server.services.cache._series_cache_core import is_live_window
from tests.unit.server.services.fenced_store import FencedStore

# 00:30 UTC on 2026-07-07. UTC-12h floors to 2026-07-06 — i.e. ET's "today",
# since New York at this instant is 20:30 on 2026-07-06.
_FIXED_UTC = dt.datetime(2026, 7, 7, 0, 30, tzinfo=dt.timezone.utc)
_UTC_YESTERDAY = "2026-07-06"  # == the UTC-12 floor / venue-local today (ET)
_TWO_DAYS_BACK = "2026-07-05"


class _FrozenDatetime(dt.datetime):
    """`datetime` whose ``now()`` is pinned to ``_FIXED_UTC``."""

    @classmethod
    def now(cls, tz=None):
        return _FIXED_UTC if tz is None else _FIXED_UTC.astimezone(tz)


@pytest.fixture
def _frozen_clock(monkeypatch):
    monkeypatch.setattr(mod, "datetime", _FrozenDatetime)


# Noon New York on a session after the shared five days: a refresh of their
# series is never one the closed market makes moot.
_OPEN_SESSION = dt.datetime(2026, 7, 1, 12, 0, tzinfo=dt.timezone(dt.timedelta(hours=-4)))


class _OpenSessionDatetime(dt.datetime):
    @classmethod
    def now(cls, tz=None):
        return _OPEN_SESSION if tz is None else _OPEN_SESSION.astimezone(tz)


@pytest.fixture
def _open_session(monkeypatch):
    from src.data_client import instrument_clock as ic
    from src.packs.finance import market_hours
    from src.server.services.cache import _ohlcv_envelope as env_mod

    for module in (ic, env_mod, mod, market_hours):
        if hasattr(module, "datetime"):
            monkeypatch.setattr(module, "datetime", _OpenSessionDatetime)


class TestIsLiveWindow:
    def test_venue_local_today_is_live(self, _frozen_clock):
        # to_date == the UTC-12 floor (ET's current date) → still growable.
        assert is_live_window(_UTC_YESTERDAY) is True

    def test_two_days_back_is_historical(self, _frozen_clock):
        # A window ending before the floor can no longer grow.
        assert is_live_window(_TWO_DAYS_BACK) is False

    def test_none_to_date_is_live(self, _frozen_clock):
        # An open-ended window (no explicit to_date) is always live.
        assert is_live_window(None) is True

    def test_unparseable_to_date_defaults_to_live(self, _frozen_clock):
        # Fail-open: a non-ISO string is never treated as narrower than live.
        assert is_live_window("not-a-date") is True


class TestExplicitLiveOverride:
    """``live=False`` pins a date-suffixed key even when the heuristic reads
    the window as live — a /bars ``before=`` page whose right edge lands in
    the UTC-12 zone must never read or fill the window-less live key."""

    def _svc(self):
        from src.server.services.cache.daily_cache_service import DailyCacheService

        DailyCacheService._instance = None
        return DailyCacheService.get_instance()

    def test_build_key_default_follows_heuristic(self, _frozen_clock):
        key = self._svc()._build_key("AAPL", "1day", "2026-01-01", _UTC_YESTERDAY, False)
        assert key == "ohlcv:AAPL.XNAS:ohlcv-1d"  # heuristic: live

    def test_build_key_live_false_forces_windowed_key(self, _frozen_clock):
        key = self._svc()._build_key(
            "AAPL", "1day", "2026-01-01", _UTC_YESTERDAY, False, live=False,
        )
        assert key == f"ohlcv:AAPL.XNAS:ohlcv-1d:2026-01-01:{_UTC_YESTERDAY}"

    @pytest.mark.asyncio
    async def test_find_cached_reads_only_the_canonical_key(
        self, _frozen_clock, monkeypatch,
    ):
        """A miss on the canonical key is a miss: no source-segmented key
        is read, and the chain is not asked for one."""
        from src.server.services.cache import daily_cache_service as dcs

        svc = self._svc()
        reads = []

        class _EmptyCache:
            async def get(self, key):
                reads.append(("get", key))

            async def mget(self, keys):
                reads.append(("mget", keys))
                return [None] * len(keys)

        monkeypatch.setattr(dcs, "get_cache_client", lambda: _EmptyCache())

        async def _provider():
            reads.append(("provider", None))

        monkeypatch.setattr(dcs, "get_market_data_provider", _provider)

        key, envelope = await svc._find_cached(
            "AAPL", "1day", "2026-01-01", _UTC_YESTERDAY, False, live=False,
        )
        assert (key, envelope) == (None, None)
        canonical = svc._build_key("AAPL", "1day", "2026-01-01", _UTC_YESTERDAY, False, live=False)
        assert reads == [("get", canonical)]


# ── Delta-splice discontinuity guard ───────────────────────────────────────
#
# The guard only compares delta bars strictly BEFORE the watermark. A delta
# window that starts AT the watermark therefore overlaps nothing on a daily
# series, and an upstream re-base (a qfq CN provider re-basing its whole
# history on a corporate action; any provider's split re-adjustment) splices in
# as a permanent step at the seam. The delta window must start one bar back.

_DAY_MS = 86_400_000
# 16:00 ET on five consecutive trading days (2026-06-22 .. 2026-06-26).
_D1 = int(dt.datetime(2026, 6, 22, 20, 0, tzinfo=dt.timezone.utc).timestamp() * 1000)
_DAYS = [_D1 + i * _DAY_MS for i in range(5)]


def _bar(ts: int, close: float) -> dict:
    return {"time": ts, "ts_event": ts, "open": close, "high": close,
            "low": close, "close": close, "volume": 1000.0}


class _FakeCache(FencedStore):
    """Minimal async cache: dict-backed get/set; TTLs are recorded, not enforced."""

    def __init__(self, store=None):
        self.store = store if store is not None else {}
        self.ttls: dict = {}

    async def get(self, key):
        return self.store.get(key)

    async def set(self, key, value, ttl=None):
        self.store[key] = value
        self.ttls[key] = ttl

    async def mget(self, keys):
        return [self.store.get(k) for k in keys]


@pytest.fixture
def _daily_svc(monkeypatch):
    """DailyCacheService wired to a fake cache and a stub provider."""
    from src.server.services.cache import daily_cache_service as dcs

    dcs.DailyCacheService._instance = None
    svc = dcs.DailyCacheService.get_instance()
    cache = _FakeCache()
    monkeypatch.setattr(dcs, "get_cache_client", lambda: cache)

    class _StubProvider:
        @staticmethod
        def source_names_for(symbol, capability, **_kw):
            return []

    async def _provider():
        return _StubProvider()

    monkeypatch.setattr(dcs, "get_market_data_provider", _provider)
    yield svc, cache
    dcs.DailyCacheService._instance = None


def _basis(source, symbol="AAPL", stated=None):
    from src.data_client.normalize import SeriesBasis

    return SeriesBasis.of(source, _ref(symbol), stated)


def _seed_envelope(cache, key, bars, publisher="fmp", revision=0, stated=None):
    from src.data_client.normalize import SeriesBasis, ref_for_key
    from src.server.services.cache._ohlcv_envelope import _build_envelope

    # The key's own instrument, so the header holds the lineage a fill of it would.
    instrument_key = key.split(":")[1]
    env = _build_envelope(
        list(bars), "open", complete=False, stored_ttl=600,
        data_date="2026-06-26", instrument_key=instrument_key, schema="ohlcv-1d",
        revision=revision, basis=SeriesBasis.of(publisher, ref_for_key(instrument_key), stated),
    )
    cache.store[key] = env
    if revision:
        cache.store[f"series-gen:{key}"] = revision
    return env


def _ref(symbol: str):
    from src.data_client.normalize import ref_for_key
    from src.server.services.cache._ohlcv_envelope import series_identity

    return ref_for_key(series_identity(symbol, "1day", False)[0])


async def _cold_fill(svc, symbol: str):
    """One full fetch-and-store of *symbol*'s daily series → ``(bars, truncated, envelope)``."""
    from src.data_client.instrument_clock import clock_for

    return await svc._fetch_and_store(
        svc._build_key(symbol, "1day", None, None, False), symbol, "1day",
        None, None, False, None,
        phase="closed", clock=clock_for(symbol, False), base_ttl=600,
    )


class TestDeltaSpliceDiscontinuity:
    @pytest.mark.asyncio
    async def test_rebased_final_bar_forces_full_refetch_and_bumps_revision(
        self, _daily_svc, monkeypatch,
    ):
        """A delta whose LAST FINAL bar moved (upstream re-base) must discard
        the cached prefix, re-fetch the whole series, and bump ``revision``."""
        svc, cache = _daily_svc
        key = "ohlcv:AAPL.XNAS:ohlcv-1d"
        cached = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
        _seed_envelope(cache, key, cached)

        calls = []

        async def _fetch_from(provider, publisher, symbol, interval,
                              from_date, to_date, is_index, user_id):
            calls.append(from_date)
            if from_date is None:  # full re-fetch after the guard fires
                return [_bar(t, (100.0 + i) / 2) for i, t in enumerate(_DAYS)], "fmp", False
            # Delta overlaps the last final bar (d4), re-based 50% by a split.
            return [_bar(_DAYS[3], 103.0 / 2), _bar(_DAYS[4], 104.0 / 2)], "fmp", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)

        await svc._delta_refresh(key, "AAPL", "1day")

        # The delta window starts at d4 — the last cached bar strictly BEFORE
        # the watermark — not at d5, or the guard has nothing to compare.
        assert calls[0] == "2026-06-25"
        assert calls[1] is None  # guard fired → full re-fetch
        stored = cache.store[key]
        assert stored["header"]["revision"] == 1
        assert [b["close"] for b in stored["records"]] == [50.0, 50.5, 51.0, 51.5, 52.0]

    @pytest.mark.asyncio
    async def test_matching_overlap_splices_normally(self, _daily_svc, monkeypatch):
        """When the overlapping final bar agrees, the cached prefix is kept and
        only the watermark bar onward comes from the delta."""
        svc, cache = _daily_svc
        key = "ohlcv:AAPL.XNAS:ohlcv-1d"
        cached = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
        _seed_envelope(cache, key, cached)

        calls = []

        async def _fetch_from(provider, publisher, symbol, interval,
                              from_date, to_date, is_index, user_id):
            calls.append(from_date)
            return [_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)], "fmp", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)

        await svc._delta_refresh(key, "AAPL", "1day")

        assert calls == ["2026-06-25"]  # one fetch only — no full re-fetch
        stored = cache.store[key]
        assert stored["header"]["revision"] == 0
        # d1..d4 from cache (the pre-watermark overlap is guard-only, never
        # duplicated), d5 refreshed from the delta.
        assert [b["close"] for b in stored["records"]] == [100.0, 101.0, 102.0, 103.0, 104.5]

    def test_delta_from_falls_back_to_watermark_for_single_bar(self):
        from src.server.services.cache.daily_cache_service import DailyCacheService

        only = [_bar(_DAYS[0], 100.0)]
        from src.data_client.instrument_clock import clock_for

        assert DailyCacheService._delta_from(only, _DAYS[0], clock_for("AAPL", False)) == "2026-06-22"

    @pytest.mark.asyncio
    async def test_a_full_refill_that_moves_final_history_bumps_the_stored_revision(
        self, _daily_svc, monkeypatch,
    ):
        """A sync refill (complete past the reopen, a stale date) stamped revision
        0 whatever the series held, so a chart polling across an overnight split
        saw no rebuild and merged the new tail onto pre-split history."""
        svc, cache = _daily_svc
        key = "ohlcv:AAPL.XNAS:ohlcv-1d"
        _seed_envelope(cache, key, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], revision=2)
        split = [_bar(t, (100.0 + i) / 2) for i, t in enumerate(_DAYS)]

        async def _fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id):
            return split, "fmp", False

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)

        _, _, env = await _cold_fill(svc, "AAPL")
        assert (env["header"]["publisher"], env["header"]["revision"]) == ("fmp", 3)
        # Refilled again on the same history, the series keeps its revision.
        _, _, env = await _cold_fill(svc, "AAPL")
        assert env["header"]["revision"] == 3


class _ClosedClock:
    """A venue closed until the next open, past every settle point."""

    tz = None
    daily_backstop = False

    def market_phase(self, now=None):
        return "closed"

    def is_closed(self, now=None):
        return True

    def current_trading_date(self, now=None):
        return "2026-06-26"

    def expected_latest_bar_ms(self, interval, now=None):
        return 0

    def seconds_until_next_open(self, now=None):
        return 50_000

    def phase_reading(self, phase):
        return phase

    # Trade dates are the venue calendar's whatever a clock reads.
    def trading_date_of(self, ms):
        from src.data_client.instrument_clock import clock_for

        return clock_for("AAPL", False).trading_date_of(ms)

    def trading_day_start_ms(self, day):
        from src.data_client.instrument_clock import clock_for

        return clock_for("AAPL", False).trading_day_start_ms(day)


class TestTruncatedClosedSeries:
    @pytest.mark.asyncio
    async def test_a_complete_truncated_series_still_refills_while_closed(
        self, _daily_svc, monkeypatch,
    ):
        """A CN series missing an archive session, fetched after the close, is
        stored complete; both refresh gates read complete-and-closed as final,
        so the gap held until the next open."""
        import time

        from src.server.services.cache._ohlcv_envelope import (
            _build_envelope,
            _needs_refresh,
            _parse_envelope,
        )

        svc, cache = _daily_svc
        clock = _ClosedClock()
        monkeypatch.setattr(mod, "clock_for", lambda *a, **k: clock)
        monkeypatch.setattr(mod, "series_clock", lambda *a, **k: clock)
        key = "ohlcv:600519.XSHG:ohlcv-1d"
        held = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS) if i != 2]
        env = _build_envelope(
            held, "closed", complete=True, stored_ttl=86_400, truncated=True,
            data_date="2026-06-26", instrument_key="600519.XSHG", schema="ohlcv-1d",
            publisher="tushare",
        )
        env["header"]["fetched_at"] = time.time() - 86_400 * 0.3
        cache.store[key] = env

        assert _needs_refresh(
            _parse_envelope(env), 86_400, interval="1day", symbol="600519.SS", clock=clock,
        )

        async def _fetch_from(provider, publisher, symbol, interval,
                              from_date, to_date, is_index, user_id):
            assert from_date is None  # refilled whole, not extended from the last bar
            return [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher, False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(key, "600519.SS", "1day")

        stored = cache.store[key]
        assert [b["time"] for b in stored["records"]] == _DAYS
        assert stored["header"]["coverage"] == {"truncated": False}


# ── Empty answers ─────────────────────────────────────────────────────────
#
# yfinance reads an upstream 500 as an empty frame, and a publisher can stop
# serving a symbol. Neither may replace a good series or freeze a dead pin.

class TestEmptyAnswers:
    @pytest.mark.asyncio
    async def test_an_empty_full_refetch_keeps_the_cached_series(self, _daily_svc, monkeypatch):
        """A truncated series full-refetches on refresh; an empty answer used to
        overwrite it, stored for the daily base TTL (a day)."""
        import time

        from src.server.services.cache._ohlcv_envelope import _build_envelope

        svc, cache = _daily_svc
        key = "ohlcv:AAPL.XNAS:ohlcv-1d"
        env = _build_envelope(
            [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "open", complete=False,
            stored_ttl=86400, truncated=True, data_date="2026-06-26",
            instrument_key="AAPL.XNAS", schema="ohlcv-1d", publisher="fmp", revision=3,
        )
        env["header"]["fetched_at"] = time.time() - 1000
        cache.store[key] = env

        async def _fetch_from(provider, publisher, symbol, interval,
                              from_date, to_date, is_index, user_id):
            assert from_date is None  # truncated base → full re-fetch
            return [], publisher, False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(key, "AAPL", "1day")

        kept = cache.store[key]
        assert [b["close"] for b in kept["records"]] == [100.0, 101.0, 102.0, 103.0, 104.0]
        assert kept["header"]["coverage"] == {"truncated": True}  # still retried
        assert kept["header"]["revision"] == 3
        assert kept["header"]["fetched_at"] > time.time() - 5  # paces the next retry
        assert 85_000 < cache.ttls[key] <= 85_400  # the key's own expiry, not a new day

    @pytest.mark.asyncio
    async def test_an_empty_refresh_with_nothing_cached_gets_the_empty_ttl(self, _daily_svc, monkeypatch):
        from src.server.services.cache._ohlcv_envelope import _EMPTY_RESULT_TTL, pin_key

        svc, cache = _daily_svc
        key = "ohlcv:AAPL.XNAS:ohlcv-1d"

        async def _fetch_chain(provider, symbol, interval, from_date, to_date,
                               is_index, user_id):
            return [], "yfinance", False

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        await svc._delta_refresh(key, "AAPL", "1day")

        assert cache.store[key]["records"] == []
        assert cache.ttls[key] == _EMPTY_RESULT_TTL
        assert pin_key("AAPL", "1day", False) not in cache.store  # an empty fill never pins

    @pytest.mark.asyncio
    async def test_an_empty_pinned_answer_falls_back_to_the_chain(self, _daily_svc, monkeypatch):
        """An empty fill never re-pins, so accepting the pinned publisher's empty
        answer kept the series empty for the pin's whole lifetime."""
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        pin = pin_key("AAPL", "1day", False)
        cache.store[pin] = {"publisher": "fmp"}
        used = []

        async def _fetch_from(provider, publisher, *a, **k):
            used.append(publisher)
            return [], publisher, False

        async def _fetch_chain(provider, symbol, interval, from_date, to_date,
                               is_index, user_id):
            used.append("chain")
            return [_bar(_DAYS[4], 104.0)], "yfinance", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        bars, _, env = await _cold_fill(svc, "AAPL")

        assert used == ["fmp", "chain"]
        assert [b["close"] for b in bars] == [104.0]
        assert env["header"]["publisher"] == "yfinance"
        # fmp and yfinance share a basis, so the pin follows the series.
        assert cache.store[pin] == {"publisher": "yfinance"}

    @pytest.mark.asyncio
    async def test_a_failed_chain_after_an_empty_pin_stores_the_empty_answer(self, _daily_svc, monkeypatch):
        from src.server.services.cache._ohlcv_envelope import _EMPTY_RESULT_TTL, pin_key

        svc, cache = _daily_svc
        pin = pin_key("AAPL", "1day", False)
        cache.store[pin] = {"publisher": "fmp"}

        async def _fetch_from(provider, publisher, *a, **k):
            return [], publisher, False

        async def _fetch_chain(*a, **k):
            raise RuntimeError("every source down")

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        bars, _, env = await _cold_fill(svc, "AAPL")

        assert bars == [] and env["stored_ttl"] == _EMPTY_RESULT_TTL
        assert cache.store[pin] == {"publisher": "fmp"}


# ── Adjustment-basis pin protection ───────────────────────────────────────

class TestBasisTransition:
    """A pinned publisher's transient failure must not silently swap the
    series' adjustment basis and pin the substitute for the pin's lifetime."""

    @pytest.mark.asyncio
    async def test_differing_treatment_keeps_pin_and_bumps_revision(
        self, _daily_svc, caplog,
    ):
        import logging

        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        cache.store[pin_key("600519.SS", "1day", False)] = {"publisher": "tushare"}

        with caplog.at_level(logging.WARNING):
            may_repin = await svc._may_repin("600519.SS", "1day", False, _basis("fmp", "600519.SS"))

        # tushare CN equities are qfq (dividend_adjusted); fmp serves CN venues raw.
        assert may_repin is False
        assert not _basis("fmp", "600519.SS").prices_like(_basis("tushare", "600519.SS"))
        assert "tushare" in caplog.text and "fmp" in caplog.text
        assert "dividend_adjusted" in caplog.text and "raw" in caplog.text

    @pytest.mark.asyncio
    async def test_same_treatment_repins_as_before(self, _daily_svc):
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        cache.store[pin_key("AAPL", "1day", False)] = {"publisher": "fmp"}
        # fmp and yfinance both serve split-adjusted bars — a plain vendor swap.
        assert await svc._may_repin("AAPL", "1day", False, _basis("yfinance", "AAPL")) is True
        assert _basis("yfinance", "AAPL").prices_like(_basis("fmp", "AAPL"))

    @pytest.mark.asyncio
    async def test_no_pin_repins(self, _daily_svc):
        svc, _ = _daily_svc
        assert await svc._may_repin("AAPL", "1day", False, _basis("fmp", "AAPL")) is True

    @pytest.mark.asyncio
    async def test_full_fetch_does_not_repin_across_a_basis_change(self, _daily_svc, monkeypatch):
        """End to end: the cold-fetch path leaves the pin on the failed
        publisher so the next refresh retries it, and stamps revision 1."""
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        pin = pin_key("600519.SS", "1day", False)
        cache.store[pin] = {"publisher": "tushare"}

        async def _fetch_from(*args, **kwargs):
            raise RuntimeError("tushare timeout")

        async def _fetch_chain(provider, symbol, interval, from_date, to_date,
                               is_index, user_id):
            return [_bar(_DAYS[4], 1700.0)], "fmp", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)

        result = await svc._full_fetch(
            "600519.SS", None, None, False, None, "closed", 600,
        )

        assert result.error is None
        assert cache.store[pin] == {"publisher": "tushare"}  # pin untouched
        assert result.header["revision"] == 1
        assert result.header["publisher"] == "fmp"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("symbol, chain, capped", [
        # fmp serves CN venues raw, the tushare head qfq: kept briefly.
        ("600519.SS", ["tushare", "fmp"], True),
        # fmp and yfinance are both split-adjusted: a plain vendor swap.
        ("AAPL", ["yfinance", "fmp"], False),
    ])
    async def test_a_window_a_fallback_fills_on_another_basis_is_kept_briefly(
        self, _daily_svc, monkeypatch, symbol, chain, capped,
    ):
        """Cached for its full TTL, the window would outlive the outage and
        page in beside the head's series across an adjustment seam."""
        from src.server.services.cache import daily_cache_service as dcs
        from src.server.services.cache._series_cache_core import _STAND_IN_TTL

        svc, cache = _daily_svc

        class _Chain:
            @staticmethod
            def source_names_for(symbol, capability, **_kw):
                return chain

        async def _provider():
            return _Chain()

        async def _fetch_chain(*args):
            return [_bar(_DAYS[4], 1700.0)], "fmp", False

        monkeypatch.setattr(dcs, "get_market_data_provider", _provider)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)

        result = await svc._full_fetch(
            symbol, "2026-01-02", "2026-03-31", False, None, "closed", 86400,
        )

        assert result.error is None
        assert (cache.ttls[result.cache_key] == _STAND_IN_TTL) is capped


class TestRulesetSupersedesPin:
    """A re-probed ruleset that moves a cell must win over pin stickiness."""

    @staticmethod
    def _route(monkeypatch, svc, first, *rest):
        from src.server.services.cache import daily_cache_service as dcs

        class _RoutedProvider:
            @staticmethod
            def source_names_for(symbol, capability, **_kw):
                return [first, *rest]

        async def _provider():
            return _RoutedProvider()

        monkeypatch.setattr(dcs, "get_market_data_provider", _provider)

    @pytest.mark.asyncio
    async def test_a_fill_decides_the_pin_on_the_pin_its_write_is_fenced_with(
        self, _daily_svc, monkeypatch,
    ):
        """While a stand-in answers this fill, another worker stores the
        chain head's series and pins it. The fill's write lands after that
        one, so it checks the pin that one wrote: a stand-in of another
        treatment leaves the head's pin alone."""
        from src.data_client.instrument_clock import clock_for
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        self._route(monkeypatch, svc, "acme", "carrier")
        key = svc._build_key("AAPL", "1day", None, None, False)

        async def _fetch_chain(*_a):
            await svc._store_fill(
                key, "AAPL", "1day", False, [_bar(t, 100.0) for t in _DAYS], _basis("acme"), False,
                phase="closed", base_ttl=600,
            )
            return _fetch([_bar(t, 200.0) for t in _DAYS], "carrier", _stated("raw", "realtime", None))

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        await svc._fetch_and_store(
            key, "AAPL", "1day", None, None, False, None,
            phase="closed", clock=clock_for("AAPL", False), base_ttl=600,
        )

        assert cache.store[key]["header"]["publisher"] == "carrier"
        assert cache.store[pin_key("AAPL", "1day", False)]["publisher"] == "acme"

    @pytest.mark.asyncio
    async def test_stale_pin_is_bypassed_on_a_cold_fetch(self, _daily_svc, monkeypatch):
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        self._route(monkeypatch, svc, first="tushare")
        cache.store[pin_key("600519.SS", "1day", False)] = {"publisher": "fmp"}
        used = []

        async def _fetch_from(provider, publisher, *a, **k):
            used.append(("pinned", publisher))
            return [_bar(_DAYS[0], 1.0)], publisher, False

        async def _fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id):
            used.append(("chain", None))
            return [_bar(_DAYS[0], 2.0)], "tushare", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        _, _, env = await _cold_fill(svc, "600519.SS")
        assert used == [("chain", None)] and env["header"]["publisher"] == "tushare"
        # A deliberate re-route: the basis change bumps the revision and re-pins.
        assert env["header"]["revision"] == 1
        assert cache.store[pin_key("600519.SS", "1day", False)] == {"publisher": "tushare"}

    @pytest.mark.asyncio
    async def test_current_pin_is_still_honored(self, _daily_svc, monkeypatch):
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        self._route(monkeypatch, svc, first="fmp")
        cache.store[pin_key("600519.SS", "1day", False)] = {"publisher": "fmp"}

        async def _fetch_from(provider, publisher, *a, **k):
            return [_bar(_DAYS[0], 1.0)], publisher, False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        _, _, env = await _cold_fill(svc, "600519.SS")
        assert env["header"]["publisher"] == "fmp"

    @pytest.mark.asyncio
    async def test_rerouted_basis_change_bumps_revision_and_repins(self, _daily_svc, monkeypatch):
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        self._route(monkeypatch, svc, first="tushare")
        cache.store[pin_key("600519.SS", "1day", False)] = {"publisher": "fmp"}
        # fmp CN daily is raw, tushare is qfq: a basis change, but a deliberate one.
        assert await svc._may_repin("600519.SS", "1day", False, _basis("tushare", "600519.SS")) is True

    @pytest.mark.asyncio
    async def test_transient_failover_still_keeps_the_pin(self, _daily_svc, monkeypatch):
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        self._route(monkeypatch, svc, first="tushare")
        cache.store[pin_key("600519.SS", "1day", False)] = {"publisher": "tushare"}
        assert await svc._may_repin("600519.SS", "1day", False, _basis("fmp", "600519.SS")) is False

    @pytest.mark.asyncio
    async def test_a_pin_off_the_head_of_the_configured_chain_is_not_current(
        self, _daily_svc, monkeypatch,
    ):
        """No ruleset loaded: a CN series pinned to fmp before tushare was
        configured ahead of it must move, or every weekly read re-pins fmp and
        the chart keeps raw bars while the sandbox reads the qfq series."""
        from src.data_client.market_data_provider import MarketDataProvider, ProviderEntry
        from src.server.services.cache import daily_cache_service as dcs
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        provider = MarketDataProvider([
            ProviderEntry("tushare", object(), {"cn"}),
            ProviderEntry("fmp", object(), {"all"}),
        ])

        async def _provider():
            return provider

        monkeypatch.setattr(dcs, "get_market_data_provider", _provider)
        assert svc._pin_is_current(provider, "fmp", "600519.SS", "1day", False) is False
        assert svc._pin_is_current(provider, "tushare", "600519.SS", "1day", False) is True

        pin = pin_key("600519.SS", "1day", False)
        cache.store[pin] = {"publisher": "fmp"}
        used = []

        async def _fetch_from(provider, publisher, *a, **k):
            used.append(publisher)
            return [_bar(_DAYS[0], 1.0)], publisher, False

        async def _fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id):
            used.append("chain")
            return [_bar(_DAYS[0], 2.0)], "tushare", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        _, _, env = await _cold_fill(svc, "600519.SS")

        assert used == ["chain"]
        assert (env["header"]["publisher"], env["header"]["revision"]) == ("tushare", 1)
        assert cache.store[pin] == {"publisher": "tushare"}

    @pytest.mark.asyncio
    async def test_delta_refresh_takes_the_new_head_whole(self, _daily_svc, monkeypatch):
        svc, cache = _daily_svc
        self._route(monkeypatch, svc, "tushare", "fmp")
        key = "ohlcv:600519.XSHG:ohlcv-1d"
        _seed_envelope(cache, key, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="fmp")
        cache.store["pin:600519.XSHG:ohlcv-1d"] = {"publisher": "fmp"}
        calls = []

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            calls.append((publisher, from_date))
            return [_bar(t, 50.0 + i) for i, t in enumerate(_DAYS)], publisher, False

        async def _fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id):
            calls.append(("chain", from_date))
            raise AssertionError("the head answered; the chain is not needed")

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        await svc._delta_refresh(key, "600519.SS", "1day")

        assert calls == [("tushare", None)]  # whole from the new head, never a delta from fmp
        stored = cache.store[key]
        assert stored["header"]["publisher"] == "tushare"
        assert stored["header"]["revision"] == 1
        assert cache.store["pin:600519.XSHG:ohlcv-1d"] == {"publisher": "tushare"}

    @pytest.mark.asyncio
    async def test_a_publisher_that_left_the_chain_refetches_in_full(
        self, _daily_svc, monkeypatch,
    ):
        svc, cache = _daily_svc
        self._route(monkeypatch, svc, "tushare")
        key = "ohlcv:600519.XSHG:ohlcv-1d"
        _seed_envelope(cache, key, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="fmp")
        calls = []

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            calls.append((publisher, from_date))
            return [], publisher, False

        async def _fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id):
            calls.append(("chain", from_date))
            return [_bar(t, 50.0 + i) for i, t in enumerate(_DAYS)], "tushare", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        await svc._delta_refresh(key, "600519.SS", "1day")

        assert calls == [("tushare", None), ("chain", None)]
        assert cache.store[key]["header"]["publisher"] == "tushare"

    @pytest.mark.asyncio
    async def test_a_pinned_substitute_extends_by_delta_while_the_head_is_out(
        self, _daily_svc, monkeypatch,
    ):
        """A same-treatment fallback re-pins itself. Read as a moved head, every
        refresh then refetched the whole history through the chain."""
        svc, cache = _daily_svc
        self._route(monkeypatch, svc, "tushare", "fmp")
        key = "ohlcv:600519.XSHG:ohlcv-1d"
        _seed_envelope(cache, key, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="fmp")
        cache.store["pin:600519.XSHG:ohlcv-1d"] = {"publisher": "fmp"}
        calls = []

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            calls.append((publisher, from_date is None))
            if publisher == "tushare":
                raise RuntimeError("tushare timeout")
            return [_bar(_DAYS[4], 104.5)], publisher, False

        async def _fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id):
            calls.append(("chain", from_date is None))
            raise AssertionError("an outage must not cost a full refetch")

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        await svc._delta_refresh(key, "600519.SS", "1day")

        assert calls == [("tushare", True), ("fmp", False)]
        stored = cache.store[key]
        assert (stored["header"]["publisher"], stored["header"]["revision"]) == ("fmp", 0)
        assert [b["close"] for b in stored["records"]][-1] == 104.5
        assert cache.store["pin:600519.XSHG:ohlcv-1d"] == {"publisher": "fmp"}


class TestFallbackFilledSeries:
    """A series a fallback filled carries the substitute as its publisher while
    the pin keeps the head of the chain: tushare (qfq) timed out, fmp (raw)
    answered, and the pin stayed on tushare at revision 1."""

    _KEY = "ohlcv:600519.XSHG:ohlcv-1d"
    _PIN = "pin:600519.XSHG:ohlcv-1d"

    def _seed(self, monkeypatch, svc, cache):
        TestRulesetSupersedesPin._route(monkeypatch, svc, "tushare", "fmp")
        _seed_envelope(
            cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
            publisher="fmp", revision=1,
        )
        cache.store[self._PIN] = {"publisher": "tushare"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("outage", ["raises", "empty"])
    async def test_a_refresh_while_the_pin_is_out_extends_the_substitute(
        self, _daily_svc, monkeypatch, outage,
    ):
        """Each refresh used to refetch the whole series through the chain and
        bump the revision again, though the stored basis never moved."""
        svc, cache = _daily_svc
        self._seed(monkeypatch, svc, cache)
        calls = []

        async def _fetch_from(provider, publisher, symbol, interval,
                              from_date, to_date, is_index, user_id):
            calls.append((publisher, from_date))
            if publisher == "tushare":
                if outage == "raises":
                    raise RuntimeError("tushare timeout")
                return [], publisher, False
            return [_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)], publisher, False

        async def _fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id):
            calls.append(("chain", from_date))
            return [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "fmp", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        await svc._delta_refresh(self._KEY, "600519.SS", "1day")

        # The pin is retried whole, then the substitute's own series extends.
        assert [(publisher, start is None) for publisher, start in calls] == [
            ("tushare", True), ("fmp", False),
        ]
        stored = cache.store[self._KEY]
        assert (stored["header"]["publisher"], stored["header"]["revision"]) == ("fmp", 1)
        assert [b["close"] for b in stored["records"]][-1] == 104.5
        assert cache.store[self._PIN] == {"publisher": "tushare"}

    @pytest.mark.asyncio
    async def test_a_recovered_pin_refills_whole_and_bumps_the_revision(
        self, _daily_svc, monkeypatch,
    ):
        """Returning to the pin's basis is a basis change too. Compared against
        the pin it read as no change, so a qfq series replaced the raw one
        under the same revision."""
        svc, cache = _daily_svc
        self._seed(monkeypatch, svc, cache)
        calls = []

        async def _fetch_from(provider, publisher, symbol, interval,
                              from_date, to_date, is_index, user_id):
            calls.append((publisher, from_date))
            return [_bar(t, 50.0 + i) for i, t in enumerate(_DAYS)], publisher, False

        async def _fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id):
            calls.append(("chain", from_date))
            return [_bar(t, 50.0 + i) for i, t in enumerate(_DAYS)], "tushare", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        await svc._delta_refresh(self._KEY, "600519.SS", "1day")

        assert calls == [("tushare", None)]
        stored = cache.store[self._KEY]
        assert (stored["header"]["publisher"], stored["header"]["revision"]) == ("tushare", 2)
        assert [b["close"] for b in stored["records"]] == [50.0, 51.0, 52.0, 53.0, 54.0]
        assert cache.store[self._PIN] == {"publisher": "tushare"}

    @pytest.mark.asyncio
    async def test_the_revision_follows_the_stored_series_not_the_pin(
        self, _daily_svc, monkeypatch,
    ):
        svc, cache = _daily_svc
        TestRulesetSupersedesPin._route(monkeypatch, svc, first="tushare")
        cache.store[self._PIN] = {"publisher": "tushare"}

        from src.packs.finance.series_lineage import Act, Kind, Lineage, decide

        fmp, tushare = _basis("fmp", "600519.SS"), _basis("tushare", "600519.SS")
        stored = {"bars": [_bar(_DAYS[3], 1.0)], "header": {"publisher": "fmp", "instrument_key": "600519.XSHG"}}
        bars = [_bar(_DAYS[3], 1.0), _bar(_DAYS[4], 2.0)]
        # Another fmp fill over an fmp series: same basis, the pin stays put.
        assert await svc._may_repin("600519.SS", "1day", False, fmp) is False
        assert decide(Kind.REFILL, stored, Lineage(0, None), bars, fmp, bars).act is Act.REPLACE
        # The pin answering over that series moves the basis back.
        assert await svc._may_repin("600519.SS", "1day", False, tushare) is True
        assert decide(Kind.REFILL, stored, Lineage(0, None), bars, tushare, bars).act is Act.REBUILD
        # With no series in hand the pin's basis is the last one the key held.
        assert decide(Kind.FILL, None, Lineage(0, tushare), bars, fmp, bars).act is Act.REBUILD


# ── A series' own statement ───────────────────────────────────────────────
#
# A series may state its lineage in its header, from a publisher no table
# lists. What it states is its lineage in the cache, and a series stating a
# treatment other than the stored one's is never spliced onto it.

def _stated(treatment="raw", tier="eod", feed_scope="venue"):
    from src.data_client.normalize import stated_lineage

    return stated_lineage({"price_treatment": treatment, "tier": tier, "feed_scope": feed_scope})


def _fetch(bars, source, stated):
    from src.data_client.base import SeriesFetch

    return SeriesFetch(bars, source, False, stated)


class TestStatedLineage:
    _KEY = "ohlcv:AAPL.XNAS:ohlcv-1d"
    _PIN = "pin:AAPL.XNAS:ohlcv-1d"

    @pytest.mark.asyncio
    async def test_a_fill_is_stored_as_what_its_series_states(self, _daily_svc, monkeypatch):
        svc, cache = _daily_svc

        async def _fetch_chain(*_a, **_k):
            return _fetch([_bar(t, 100.0) for t in _DAYS], "acme", _stated())

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        _, _, env = await _cold_fill(svc, "AAPL")

        header = env["header"]
        assert (header["publisher"], header["price_treatment"], header["tier"], header["feed_scope"]) == (
            "acme", "raw", "eod", "venue",
        )
        assert cache.store[self._PIN] == {"publisher": "acme", "price_treatment": "raw", "feed_scope": "venue"}

    @pytest.mark.asyncio
    async def test_a_series_stating_nothing_is_stored_as_before(self, _daily_svc, monkeypatch):
        svc, cache = _daily_svc

        async def _fetch_chain(*_a, **_k):
            return [_bar(t, 100.0) for t in _DAYS], "acme", False

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        _, _, env = await _cold_fill(svc, "AAPL")

        header = env["header"]
        assert (header["price_treatment"], header["tier"], header["feed_scope"]) == (
            "split_adjusted", "realtime", "composite",
        )
        assert cache.store[self._PIN] == {"publisher": "acme"}

    @pytest.mark.asyncio
    async def test_a_delta_stating_another_treatment_is_never_spliced(self, _daily_svc, monkeypatch):
        # The overlap agrees, so the seam check alone would splice raw bars
        # onto split-adjusted history.
        svc, cache = _daily_svc
        _seed_envelope(cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="acme")
        calls = []

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            calls.append(from_date)
            if from_date is None:
                return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS) if i >= 2], "acme", _stated())
            return _fetch([_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)], "acme", _stated())

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        assert calls == ["2026-06-25", None]
        stored = cache.store[self._KEY]
        assert [b["time"] for b in stored["records"]] == _DAYS[2:]
        assert (stored["header"]["price_treatment"], stored["header"]["tier"]) == ("raw", "eod")
        assert stored["header"]["revision"] == 1

    @pytest.mark.asyncio
    async def test_a_delta_stating_the_stored_treatment_splices(self, _daily_svc, monkeypatch):
        svc, cache = _daily_svc
        _seed_envelope(
            cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
            publisher="acme", stated=_stated(),
        )

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            assert from_date == "2026-06-25"
            return _fetch([_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)], "acme", _stated())

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        stored = cache.store[self._KEY]
        assert [b["close"] for b in stored["records"]] == [100.0, 101.0, 102.0, 103.0, 104.5]
        assert (stored["header"]["price_treatment"], stored["header"]["revision"]) == ("raw", 0)

    @pytest.mark.asyncio
    async def test_an_empty_delta_keeps_what_the_series_stated(self, _daily_svc, monkeypatch):
        svc, cache = _daily_svc
        _seed_envelope(
            cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
            publisher="acme", stated=_stated(),
        )

        async def _fetch_from(*_a, **_k):
            return [], "acme", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        header = cache.store[self._KEY]["header"]
        assert (header["price_treatment"], header["tier"], header["feed_scope"]) == ("raw", "eod", "venue")

    @staticmethod
    async def _windowed_fill(svc, monkeypatch, fetched):
        from src.data_client.instrument_clock import clock_for

        async def _fetch_chain(*_a, **_k):
            return _fetch(fetched, "acme", _stated())

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        return await svc._fetch_and_store(
            "ohlcv:AAPL.XNAS:ohlcv-1d", "AAPL", "1day", "2026-06-19", None, False, None,
            phase="closed", clock=clock_for("AAPL", False), base_ttl=600,
        )

    @pytest.mark.asyncio
    async def test_older_history_of_another_treatment_is_refused(self, _daily_svc, monkeypatch):
        # A source whose treatment depends on the window asked must not swap
        # the live series for an older page.
        svc, cache = _daily_svc
        held = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
        _seed_envelope(cache, self._KEY, held, publisher="acme")
        older = [_bar(_D1 - 3 * _DAY_MS, 90.0)] + held[:2]

        bars, _, env = await self._windowed_fill(svc, monkeypatch, older)

        assert [b["time"] for b in bars] == _DAYS
        assert (env["header"]["price_treatment"], env["header"]["revision"]) == ("split_adjusted", 0)
        assert self._PIN not in cache.store

    @pytest.mark.asyncio
    async def test_a_covering_refetch_of_another_treatment_replaces_the_series(
        self, _daily_svc, monkeypatch,
    ):
        # An explicit start that needed a fresh copy, from a publisher that
        # changed treatment for the whole series: the new series wins.
        svc, cache = _daily_svc
        held = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
        _seed_envelope(cache, self._KEY, held, publisher="acme")
        newer = _DAYS[-1] + _DAY_MS
        covering = [_bar(_D1 - 3 * _DAY_MS, 90.0)] + held + [_bar(newer, 105.0)]

        bars, _, env = await self._windowed_fill(svc, monkeypatch, covering)

        assert [b["time"] for b in bars] == [b["time"] for b in covering]
        assert (env["header"]["price_treatment"], env["header"]["revision"]) == ("raw", 1)

    @pytest.mark.asyncio
    async def test_an_empty_delta_on_a_series_stating_nothing_leaves_the_pin_alone(
        self, _daily_svc, monkeypatch,
    ):
        # A stored header carries every field; only what the series stated may
        # be read back as stated.
        svc, cache = _daily_svc
        _seed_envelope(cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="fmp")
        cache.store[self._PIN] = {"publisher": "fmp"}

        async def _fetch_from(*_a, **_k):
            return [], "fmp", False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        assert cache.store[self._PIN] == {"publisher": "fmp"}
        assert "stated" not in cache.store[self._KEY]["header"]

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("_open_session")
    async def test_a_source_stating_by_window_costs_one_whole_fetch_per_cooldown(
        self, _daily_svc, monkeypatch,
    ):
        svc, cache = _daily_svc
        held = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
        _seed_envelope(cache, self._KEY, held, publisher="acme", stated=_stated("split_adjusted"))
        calls = []
        whole = held[:-1] + [_bar(_DAYS[4], 104.5), _bar(_DAYS[4] + _DAY_MS, 105.0)]

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            calls.append(from_date)
            if from_date is None:  # the whole series: the cached treatment, and fresher
                return _fetch([dict(b) for b in whole], "acme", _stated("split_adjusted"))
            return _fetch([_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)], "acme", _stated("raw"))

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        for _ in range(3):
            await svc._delta_refresh(self._KEY, "AAPL", "1day")

        # Delta, whole, then deltas from the newer bar the whole answer added.
        assert calls == ["2026-06-25", None, "2026-06-26", "2026-06-26"]
        stored = cache.store[self._KEY]
        # The whole answer is stored: its newer bar is served, history unmoved.
        assert [b["close"] for b in stored["records"]] == [b["close"] for b in whole]
        assert (stored["header"]["price_treatment"], stored["header"]["revision"]) == ("split_adjusted", 0)

        # Once the hold lapses, one more whole fetch; the same series again
        # moves nothing.
        del cache.store[f"basis-hold:{self._KEY}"]
        await svc._delta_refresh(self._KEY, "AAPL", "1day")
        assert calls[4:] == ["2026-06-26", None]
        stored = cache.store[self._KEY]
        assert [b["close"] for b in stored["records"]] == [b["close"] for b in whole]
        assert stored["header"]["revision"] == 0

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("_open_session")
    async def test_a_flip_flopping_series_bumps_once_per_real_change(self, _daily_svc, monkeypatch):
        svc, cache = _daily_svc
        _seed_envelope(
            cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
            publisher="acme", stated=_stated("split_adjusted"),
        )
        now = {"treatment": "raw"}

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            if from_date is None:
                return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "acme", _stated(now["treatment"]))
            return _fetch([_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.0)], "acme", _stated(now["treatment"]))

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        revisions = []
        for treatment in ("raw", "raw", "split_adjusted", "split_adjusted"):
            now["treatment"] = treatment
            await svc._delta_refresh(self._KEY, "AAPL", "1day")
            header = cache.store[self._KEY]["header"]
            revisions.append((header["price_treatment"], header["revision"]))

        assert revisions == [
            ("raw", 1), ("raw", 1), ("split_adjusted", 2), ("split_adjusted", 2),
        ]

    def test_a_series_stating_nothing_stores_no_statement(self):
        from src.server.services.cache._ohlcv_envelope import _build_envelope, header_statement

        plain = _build_envelope([_bar(_DAYS[0], 1.0)], "open", False, instrument_key="AAPL.XNAS", publisher="fmp")
        assert "stated" not in plain["header"] and header_statement(plain["header"]) is None
        said = _build_envelope(
            [_bar(_DAYS[0], 1.0)], "open", False, instrument_key="AAPL.XNAS",
            basis=_basis("acme", stated=_stated(feed_scope=None)),
        )
        assert said["header"]["stated"] == ["price_treatment", "tier"]
        assert header_statement(said["header"]) == _stated(feed_scope=None)


    @pytest.mark.asyncio
    async def test_the_pin_compares_what_its_series_stated(self, _daily_svc):
        # A raw stand-in for a pin whose series stated raw is a same-basis swap,
        # whatever the pinned publisher's row declares.
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        fmp = _basis("fmp", "600519.SS")
        cache.store[pin_key("600519.SS", "1day", False)] = {"publisher": "tushare", "price_treatment": "raw"}
        assert fmp.prices_like((await svc._read_pin("600519.SS", "1day", False)).basis)
        assert await svc._may_repin("600519.SS", "1day", False, fmp) is True
        cache.store[pin_key("600519.SS", "1day", False)] = {"publisher": "tushare"}
        assert not fmp.prices_like((await svc._read_pin("600519.SS", "1day", False)).basis)


    @pytest.mark.asyncio
    async def test_a_history_move_whose_refetch_changes_treatment_bumps_once(
        self, _daily_svc, monkeypatch,
    ):
        # The delta disagrees with final history and the whole refetch states
        # another treatment too: one rebuild, one revision.
        svc, cache = _daily_svc
        _seed_envelope(
            cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
            publisher="acme", revision=3, stated=_stated("split_adjusted"),
        )

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            if from_date is None:
                return _fetch([_bar(t, 50.0 + i) for i, t in enumerate(_DAYS)], "acme", _stated("raw"))
            return _fetch([_bar(_DAYS[3], 51.5), _bar(_DAYS[4], 52.0)], "acme", _stated("split_adjusted"))

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        header = cache.store[self._KEY]["header"]
        assert (header["price_treatment"], header["revision"]) == ("raw", 4)

    @pytest.mark.asyncio
    async def test_a_delta_turning_end_of_day_drops_the_forming_bar(self, _daily_svc, monkeypatch):
        # The source now states end of day for the same treatment and ends at
        # yesterday; the cached series holds today's forming bar, which an
        # end-of-day series would read as final and take no ticks onto.
        svc, cache = _daily_svc
        _seed_envelope(cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="acme")
        eod = _stated("split_adjusted", feed_scope="composite")
        calls = []

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            calls.append(from_date)
            if from_date is None:
                return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:4])], "acme", eod)
            return _fetch([_bar(_DAYS[2], 102.0), _bar(_DAYS[3], 103.0)], "acme", eod)

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        assert calls == ["2026-06-25", None]
        stored = cache.store[self._KEY]
        assert [b["time"] for b in stored["records"]] == _DAYS[:4]
        # A reader merging deltas never deletes a bar, so only a new revision
        # takes the dropped one off an open chart.
        assert (stored["header"]["tier"], stored["header"]["revision"]) == ("eod", 1)
        assert f"basis-hold:{self._KEY}" not in cache.store

    @pytest.mark.asyncio
    async def test_turning_end_of_day_without_dropping_a_bar_keeps_the_revision(
        self, _daily_svc, monkeypatch,
    ):
        svc, cache = _daily_svc
        _seed_envelope(cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:4])], publisher="acme")
        eod = _stated("split_adjusted", feed_scope="composite")

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            if from_date is None:
                return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:4])], "acme", eod)
            return _fetch([_bar(_DAYS[3], 103.0)], "acme", eod)

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        stored = cache.store[self._KEY]
        assert [b["time"] for b in stored["records"]] == _DAYS[:4]
        assert (stored["header"]["tier"], stored["header"]["revision"]) == ("eod", 0)

    @pytest.mark.asyncio
    async def test_a_fill_turning_end_of_day_that_drops_the_forming_bar_moves_the_revision(
        self, _daily_svc, monkeypatch,
    ):
        svc, cache = _daily_svc
        _seed_envelope(cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="acme")

        async def _fetch_chain(*_a, **_k):
            return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:4])], "acme", _stated("split_adjusted", feed_scope="composite"))

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        bars, _, env = await _cold_fill(svc, "AAPL")

        assert [b["time"] for b in bars] == _DAYS[:4]
        assert (env["header"]["tier"], env["header"]["revision"]) == ("eod", 1)

    @pytest.mark.asyncio
    async def test_a_shorter_fill_turning_end_of_day_replaces_the_wider_live_series(
        self, _daily_svc, monkeypatch,
    ):
        # The cached live series reaches back further than the window asked,
        # and the bars they share agree. Keeping it as the longer series would
        # keep the live tier and its forming bar after the source said end of day.
        svc, cache = _daily_svc
        older = _D1 - 3 * _DAY_MS
        _seed_envelope(
            cache, self._KEY, [_bar(older, 97.0)] + [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
            publisher="acme",
        )
        eod = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:4])]

        async def _fetch_chain(*_a, **_k):
            return _fetch(eod, "acme", _stated("split_adjusted", feed_scope="composite"))

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        from src.data_client.instrument_clock import clock_for

        bars, _, env = await svc._fetch_and_store(
            self._KEY, "AAPL", "1day", "2026-06-22", None, False, None,
            phase="closed", clock=clock_for("AAPL", False), base_ttl=600,
        )

        assert [b["time"] for b in bars] == _DAYS[:4]
        assert (env["header"]["tier"], env["header"]["revision"]) == ("eod", 1)
        # The window is the fill's own: a wider request refetches end of day.
        assert env["window"] == {"from": "2026-06-22", "default": False}

    @pytest.mark.asyncio
    async def test_a_shorter_default_fill_of_another_treatment_replaces_the_series(
        self, _daily_svc, monkeypatch,
    ):
        # The default window reaches less far back than the widened series and
        # the final bars they share agree, but it states another treatment and
        # a fresher close: the series' own publisher changed it, so it is not
        # kept as the longer series.
        svc, cache = _daily_svc
        _seed_envelope(cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="acme")
        raw = [_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 109.0)]

        async def _fetch_chain(*_a, **_k):
            return _fetch(raw, "acme", _stated("raw", tier="realtime"))

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        bars, _, env = await _cold_fill(svc, "AAPL")

        assert [b["close"] for b in bars] == [103.0, 109.0]
        assert (env["header"]["price_treatment"], env["header"]["revision"]) == ("raw", 1)

    @pytest.mark.asyncio
    async def test_a_whole_refill_turning_end_of_day_drops_the_forming_bar(self, _daily_svc, monkeypatch):
        svc, cache = _daily_svc
        env = _seed_envelope(cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="acme")
        env["header"]["coverage"] = {"truncated": True}  # refilled whole on the default window

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            assert from_date is None
            return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:4])], "acme", _stated("split_adjusted", feed_scope="composite"))

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        stored = cache.store[self._KEY]
        assert [b["time"] for b in stored["records"]] == _DAYS[:4]
        assert (stored["header"]["tier"], stored["header"]["revision"]) == ("eod", 1)

    @pytest.mark.parametrize("cached, kept", [
        # New bars saying nothing of their tier are no longer a settled series.
        ("eod", "realtime"),
        ("delayed_15m", "delayed_15m"),
    ])
    @pytest.mark.asyncio
    async def test_new_bars_stating_no_tier_inherit_a_live_tier_but_not_end_of_day(
        self, _daily_svc, monkeypatch, cached, kept,
    ):
        svc, cache = _daily_svc
        _seed_envelope(
            cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:4])],
            publisher="acme", stated=_stated("split_adjusted", tier=cached, feed_scope="composite"),
        )

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            assert from_date is not None
            return _fetch([_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.0)], "acme", None)

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        stored = cache.store[self._KEY]
        assert [b["time"] for b in stored["records"]] == _DAYS
        assert (stored["header"]["tier"], stored["header"]["price_treatment"]) == (kept, "split_adjusted")
        assert stored["header"]["revision"] == 0

    @pytest.mark.asyncio
    async def test_a_window_stating_end_of_day_alone_is_held(self, _daily_svc, monkeypatch):
        # Only the delta's window says end of day; the whole series does not.
        svc, cache = _daily_svc
        _seed_envelope(cache, self._KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="acme")

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            if from_date is None:
                return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "acme", None)
            return _fetch([_bar(_DAYS[3], 103.0)], "acme", _stated("split_adjusted", feed_scope="composite"))

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        stored = cache.store[self._KEY]
        assert [b["time"] for b in stored["records"]] == _DAYS
        assert stored["header"]["tier"] == "realtime"
        assert f"basis-hold:{self._KEY}" in cache.store

    @pytest.mark.parametrize("field, value", [
        ("price_treatment", "total_return"),
        ("tier", "hourly"),
    ])
    @pytest.mark.asyncio
    async def test_a_stored_statement_this_build_does_not_know_is_a_miss(
        self, _daily_svc, monkeypatch, field, value,
    ):
        # Labelled by its publisher's row instead, it would read as qfq and
        # realtime; the wire refuses such a series, and the cache refetches it.
        from src.server.services.cache._ohlcv_envelope import _parse_envelope

        svc, cache = _daily_svc
        env = _seed_envelope(
            cache, "ohlcv:600519.XSHG:ohlcv-1d", [_bar(t, 100.0) for t in _DAYS],
            publisher="tushare", stated=_stated(),
        )
        env["header"][field] = value
        assert _parse_envelope(env) is None
        assert await svc._find_cached("600519.SS", "1day", None, None, False) == (None, None)

        async def _fetch_chain(*_a, **_k):
            return _fetch([_bar(t, 90.0) for t in _DAYS], "tushare", _stated())

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        result = await svc.get_stock_daily("600519.SS")
        assert result.cached is False
        header = cache.store["ohlcv:600519.XSHG:ohlcv-1d"]["header"]
        assert (header["price_treatment"], header["tier"]) == ("raw", "eod")

    @pytest.mark.asyncio
    async def test_a_pin_naming_a_treatment_this_build_does_not_know_reads_as_none(self, _daily_svc):
        from src.server.services.cache._ohlcv_envelope import pin_key

        svc, cache = _daily_svc
        cache.store[pin_key("AAPL", "1day", False)] = {"publisher": "acme", "price_treatment": "total_return"}
        pin = await svc._read_pin("AAPL", "1day", False)
        assert (pin.basis, pin.current) == (None, False)


def test_a_delta_splices_only_onto_the_series_it_continues():
    from src.server.services.cache._ohlcv_envelope import _build_envelope, _parse_envelope
    from src.packs.finance.series_lineage import Act, Kind, Lineage, Why, decide

    def stored_on(basis, days=_DAYS):
        return _parse_envelope(_build_envelope(
            [_bar(t, 100.0 + i) for i, t in enumerate(days)], "open", False,
            instrument_key="AAPL.XNAS", basis=basis,
        ))

    def delta(stored, bars, fill):
        decision = decide(Kind.DELTA, stored, Lineage(0, None), bars, fill, bars)
        return decision.act, decision.why

    held = _basis("acme", stated=_stated("split_adjusted", feed_scope="composite"))
    stored = stored_on(held)
    agreeing = [_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)]
    moved = [_bar(_DAYS[3], 90.0), _bar(_DAYS[4], 91.0)]
    raw = _basis("acme", stated=_stated("raw"))

    assert delta(stored, agreeing, held) == (Act.SPLICE, None)
    assert delta(stored, moved, held) == (Act.REFETCH, Why.HISTORY_MOVED)
    # Another treatment is never spliced, even where the bars agree, and it
    # is the reason given when history moved too.
    assert delta(stored, agreeing, raw) == (Act.REFETCH, Why.BASIS_MOVED)
    assert delta(stored, moved, raw) == (Act.REFETCH, Why.BASIS_MOVED)
    # An empty delta has no basis.
    assert delta(stored, [], raw) == (Act.SPLICE, None)
    # End of day over a live series of the same treatment is another basis;
    # a live delta onto an end-of-day series continues it, and moves the
    # revision only when it moves a final bar, the newest included.
    live = _basis("acme")
    assert delta(stored_on(live), agreeing, held) == (Act.REFETCH, Why.BASIS_MOVED)
    assert delta(stored_on(held, _DAYS[:4]), agreeing, live) == (Act.SPLICE, None)
    assert delta(stored, agreeing, live) == (Act.SPLICE, None)
    assert delta(stored, [_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 110.0)], live) == (
        Act.REFETCH, Why.HISTORY_MOVED,
    )
    # Every bar of an end-of-day series is final, its newest too.
    assert delta(stored_on(held, _DAYS[:4]), moved, live) == (Act.REFETCH, Why.HISTORY_MOVED)
    assert held.changes_from(live) == "tier eod, cached realtime"
    # The same chain entry carrying another publisher's series is another
    # basis, whatever it states or its bars say.
    beta = _basis("acme", stated=held.stated._replace(publisher="beta"))
    assert delta(stored, agreeing, beta) == (Act.REFETCH, Why.BASIS_MOVED)
    assert delta(stored, [], beta) == (Act.SPLICE, None)


class TestStatedPublisher:
    """A source carrying several publishers' series under one chain name: the
    series refills from the chain entry, and is credited to who published it."""

    @pytest.mark.asyncio
    async def test_the_chain_entry_refills_and_the_stated_publisher_is_credited(
        self, _daily_svc, monkeypatch,
    ):
        from src.data_client.normalize import StatedLineage
        from src.server.services.cache._ohlcv_envelope import header_statement, series_publisher

        svc, cache = _daily_svc
        stated = _stated()._replace(publisher="acme")

        async def _fetch_chain(*_a, **_k):
            return _fetch([_bar(t, 100.0) for t in _DAYS], "carrier", stated)

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        _, _, env = await _cold_fill(svc, "AAPL")

        header = env["header"]
        assert (header["publisher"], header["stated_publisher"], series_publisher(header)) == (
            "carrier", "acme", "acme",
        )
        assert header_statement(header).publisher == "acme"
        assert cache.store["pin:AAPL.XNAS:ohlcv-1d"]["publisher"] == "carrier"

        # A publisher stated as the chain entry's own name is not repeated.
        async def _own(*_a, **_k):
            return _fetch([_bar(t, 100.0) for t in _DAYS], "carrier", StatedLineage(publisher="carrier"))

        monkeypatch.setattr(svc, "_fetch_chain", _own)
        cache.store.clear()
        _, _, env = await _cold_fill(svc, "AAPL")
        assert "stated_publisher" not in env["header"]

    @pytest.mark.asyncio
    async def test_a_refill_after_a_lapse_is_the_same_publisher_s_series(
        self, _daily_svc, monkeypatch,
    ):
        # The data key lapsed; the record of the last series names who
        # published it, so the same publisher's refill keeps the revision and
        # another's moves it.
        svc, cache = _daily_svc
        answers = ["acme", "acme", "beta"]

        async def _fetch_chain(*_a, **_k):
            return _fetch([_bar(t, 100.0) for t in _DAYS], "carrier", _stated()._replace(publisher=answers.pop(0)))

        monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
        monkeypatch.setattr(svc, "_fetch_from", _fetch_chain)
        revisions = []
        for _ in range(3):
            cache.store.pop(self._KEY, None)
            revisions.append((await _cold_fill(svc, "AAPL"))[2]["header"]["revision"])
        assert revisions == [0, 0, 1]

    _KEY = "ohlcv:AAPL.XNAS:ohlcv-1d"

    def _seed_acme(self, cache):
        cached = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
        return _seed_envelope(
            cache, self._KEY, cached, publisher="carrier", stated=_stated()._replace(publisher="acme"),
        )

    @pytest.mark.asyncio
    async def test_a_delta_from_another_publisher_replaces_the_series_whole(
        self, _daily_svc, monkeypatch,
    ):
        svc, cache = _daily_svc
        self._seed_acme(cache)
        beta = _stated()._replace(publisher="beta")
        calls = []

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            calls.append(from_date)
            if from_date is None:
                return _fetch([_bar(t, 200.0 + i) for i, t in enumerate(_DAYS)], "carrier", beta)
            # Agrees with the stored history at the seam; only its publisher differs.
            return _fetch([_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)], "carrier", beta)

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        assert calls == ["2026-06-25", None]
        stored = cache.store[self._KEY]
        assert (stored["header"]["stated_publisher"], stored["header"]["revision"]) == ("beta", 1)
        assert [b["close"] for b in stored["records"]] == [200.0, 201.0, 202.0, 203.0, 204.0]

    @pytest.mark.asyncio
    async def test_a_publisher_credited_only_to_the_delta_window_is_held(self, _daily_svc, monkeypatch):
        # The route credits the delta's window to beta and the whole series to
        # acme: one whole fetch, no revision bump, then the hold stops the loop.
        svc, cache = _daily_svc
        self._seed_acme(cache)
        beta = _stated()._replace(publisher="beta")
        acme = _stated()._replace(publisher="acme")
        calls = []

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            calls.append(from_date)
            if from_date is None:
                return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "carrier", acme)
            return _fetch([_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)], "carrier", beta)

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        for _ in range(3):
            await svc._delta_refresh(self._KEY, "AAPL", "1day")

        assert calls == ["2026-06-25", None, "2026-06-25", "2026-06-25"]
        header = cache.store[self._KEY]["header"]
        assert (header["stated_publisher"], header["revision"]) == ("acme", 0)
        assert f"basis-hold:{self._KEY}" in cache.store

    @pytest.mark.asyncio
    async def test_a_new_treatment_refetched_as_another_publishers_series_bumps_the_revision(
        self, _daily_svc, monkeypatch,
    ):
        # The delta states raw; the whole series comes back in the cached
        # treatment but as beta's. That replaces the series: a rebuild, not
        # the source disagreeing with itself.
        svc, cache = _daily_svc
        self._seed_acme(cache)

        async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
            if from_date is None:
                return _fetch(
                    [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "carrier",
                    _stated()._replace(publisher="beta"),
                )
            return _fetch([_bar(_DAYS[3], 103.0)], "carrier", _stated("split_adjusted")._replace(publisher="acme"))

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(self._KEY, "AAPL", "1day")

        header = cache.store[self._KEY]["header"]
        assert (header["stated_publisher"], header["revision"]) == ("beta", 1)
        assert f"basis-hold:{self._KEY}" not in cache.store

    def test_another_publishers_window_never_extends_the_series(self, _daily_svc):
        from src.data_client.instrument_clock import clock_for
        from src.server.services.cache._ohlcv_envelope import _parse_envelope, extend_series

        _, cache = _daily_svc
        stored = _parse_envelope(self._seed_acme(cache))
        window = [_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)]

        def extended(publisher):
            basis = _basis("carrier", stated=_stated()._replace(publisher=publisher))
            return extend_series(stored, window, basis, "2026-06-25", clock=clock_for("AAPL"))[0]

        assert len(extended("acme")) == 5
        assert extended("beta") == window

    @pytest.mark.asyncio
    async def test_a_paged_fill_from_another_publisher_replaces_the_series(
        self, _daily_svc, monkeypatch,
    ):
        from src.data_client.instrument_clock import clock_for

        svc, cache = _daily_svc
        short = [_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.0)]

        async def fill(publisher):
            self._seed_acme(cache)

            async def _fetch_chain(*_a, **_k):
                return _fetch(short, "carrier", _stated()._replace(publisher=publisher))

            monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
            await svc._fetch_and_store(
                self._KEY, "AAPL", "1day", "2026-06-25", None, False, None,
                phase="closed", clock=clock_for("AAPL"), base_ttl=600,
            )
            return cache.store[self._KEY]

        # Its own publisher's shorter answer keeps the longer series.
        kept = await fill("acme")
        assert (len(kept["records"]), kept["header"]["revision"]) == (5, 0)
        moved = await fill("beta")
        assert [b["close"] for b in moved["records"]] == [103.0, 104.0]
        assert (moved["header"]["stated_publisher"], moved["header"]["revision"]) == ("beta", 1)


class TestEndOfDaySettle:
    """An end-of-day feed publishes at no set time after the close, so its
    series is final only once it holds that session, never by the clock."""

    @staticmethod
    def _clock(latest: str):
        class _Clock(_ClosedClock):
            def expected_latest_daily_date(self, now=None):
                return latest

        return _Clock()

    @pytest.mark.parametrize("interval_ms", [_DAY_MS, 60_000], ids=["daily", "intraday"])
    def test_settles_on_its_newest_session_not_the_clock(self, interval_ms):
        from market_protocol.enums import Tier

        from src.server.services.cache._ohlcv_envelope import is_settled_complete

        day = [_bar(_DAYS[3], 1.0)] if interval_ms == _DAY_MS else [
            _bar(_DAYS[3] - 60_000, 1.0), _bar(_DAYS[3], 1.0),
        ]
        session = "2026-06-25"
        assert is_settled_complete("closed", day, self._clock(session), Tier.EOD) is True
        # The day after: that session's bars are not out yet.
        assert is_settled_complete("closed", day, self._clock("2026-06-26"), Tier.EOD) is False
        assert is_settled_complete("open", day, self._clock(session), Tier.EOD) is False


# ── The US overnight session ───────────────────────────────────────────────
#
# From the session of 2026-12-07 US equities trade 21:00 to 04:00 New York.
# A series from a publisher whose bars carry it stays open (re-polled at the
# soft TTL, as in extended hours); one whose bars stop at the regular session
# settles and waits for the regular open, as an index does.

_MON_NIGHT = dt.datetime(2026, 12, 7, 22, 0, tzinfo=dt.timezone(dt.timedelta(hours=-5)))


class _NightDatetime(dt.datetime):
    @classmethod
    def now(cls, tz=None):
        return _MON_NIGHT if tz is None else _MON_NIGHT.astimezone(tz)


def _freeze_night(monkeypatch):
    from src.data_client import instrument_clock as ic
    from src.server.services.cache import _ohlcv_envelope as env_mod

    for module in (ic, env_mod, mod):
        monkeypatch.setattr(module, "datetime", _NightDatetime)


@pytest.fixture
def _intraday_night(monkeypatch):
    from src.server.services.cache import intraday_cache_service as ics

    _freeze_night(monkeypatch)
    ics.IntradayCacheService._instance = None
    svc = ics.IntradayCacheService.get_instance()
    cache = _FakeCache()
    monkeypatch.setattr(ics, "get_cache_client", lambda: cache)

    class _StubProvider:
        @staticmethod
        def source_names_for(symbol, capability, **_kw):
            return []

    async def _provider():
        return _StubProvider()

    monkeypatch.setattr(ics, "get_market_data_provider", _provider)
    yield svc, cache
    ics.IntradayCacheService._instance = None


def _night_bars():
    close = int(dt.datetime(2026, 12, 7, 15, 59, tzinfo=dt.timezone(dt.timedelta(hours=-5))).timestamp() * 1000)
    return [_bar(close - 60_000, 100.0), _bar(close, 101.0)]


class TestOvernightSeries:
    @pytest.mark.asyncio
    async def test_an_extended_hours_series_stays_open_overnight(self, _intraday_night):
        from src.data_client.instrument_clock import clock_for
        from src.server.services.cache._ohlcv_envelope import _needs_refresh, _parse_envelope

        svc, cache = _intraday_night
        clock = clock_for("AAPL", False)
        env = await svc._store_fill(
            "k", "AAPL", "1min", False, _night_bars(), _basis("langalpha-data", "AAPL"), False,
            phase=clock.market_phase(), base_ttl=90,
        )
        assert (env["market_phase"], env["complete"], cache.ttls["k"]) == ("overnight", False, 90)
        assert env["header"]["latest_trading_date"] == "2026-12-08"
        parsed = _parse_envelope(env)
        parsed["fetched_at"] -= 60  # past the soft TTL: a delta refresh is due
        assert _needs_refresh(parsed, 90, interval="1min", symbol="AAPL", clock=clock) is True
        parsed["fetched_at"] += 50
        assert _needs_refresh(parsed, 90, interval="1min", symbol="AAPL", clock=clock) is False

    @pytest.mark.asyncio
    async def test_a_ttl_of_zero_stores_the_series_for_the_cache_s_safety_ttl(self, _intraday_night):
        """A configured TTL of 0 has the cache keep the series its safety
        TTL; the envelope says so, and the lineage outlives it by the margin."""
        from src.data_client.instrument_clock import clock_for
        from src.packs.finance.series_lineage import LINEAGE_MARGIN, lineage_key
        from src.utils.cache.redis_cache import SAFETY_TTL

        svc, cache = _intraday_night
        clock = clock_for("AAPL", False)
        env = await svc._store_fill(
            "k", "AAPL", "1min", False, _night_bars(), _basis("langalpha-data", "AAPL"), False,
            phase=clock.market_phase(), base_ttl=0,
        )
        assert (env["complete"], env["stored_ttl"], cache.ttls["k"]) == (False, SAFETY_TTL, SAFETY_TTL)
        assert cache.ttls[lineage_key("k")] == SAFETY_TTL + LINEAGE_MARGIN

    @pytest.mark.asyncio
    async def test_a_regular_only_series_settles_until_the_regular_open(self, _intraday_night):
        from src.data_client.instrument_clock import clock_for
        from src.server.services.cache._ohlcv_envelope import _needs_refresh, _parse_envelope
        from src.server.services.cache.intraday_cache_service import _should_discard_envelope

        svc, cache = _intraday_night
        clock = clock_for("AAPL", False)
        env = await svc._store_fill(
            "k", "AAPL", "1min", False, _night_bars(), _basis("fmp", "AAPL"), False,
            phase=clock.market_phase(), base_ttl=90,
        )
        assert (env["market_phase"], env["complete"]) == ("closed", True)
        assert cache.ttls["k"] == int(11.5 * 3600)  # Tuesday's 09:30
        parsed = _parse_envelope(env)
        parsed["fetched_at"] -= 3600
        read_clock = await svc._series_clock("AAPL", "1min", False, "fmp", "fmp")
        assert _needs_refresh(parsed, 90, interval="1min", symbol="AAPL", clock=read_clock) is False
        assert _should_discard_envelope(parsed, interval="1min", clock=read_clock) is False
        # Read on the listing's own clock it would refetch on every read.
        assert _needs_refresh(parsed, 90, interval="1min", symbol="AAPL", clock=clock) is True

    @pytest.mark.parametrize("head, complete", [
        # A stand-in for a head that serves extended hours: the series stays
        # open, so the retry that hands it back to the head still runs.
        ("langalpha-data", False),
        # The publisher heads the chain, or the head stops at the close too.
        ("fmp", True),
        ("yfinance", True),
    ])
    @pytest.mark.asyncio
    async def test_a_regular_only_stand_in_keeps_the_listing_clock(self, _intraday_night, monkeypatch, head, complete):
        from src.data_client.instrument_clock import clock_for

        svc, cache = _intraday_night

        class _Chain:
            @staticmethod
            def source_names_for(symbol, capability, **_kw):
                return [head, "fmp"]

        async def _provider():
            return _Chain()

        monkeypatch.setattr(svc, "_provider", _provider)
        clock = clock_for("AAPL", False)
        env = await svc._store_fill(
            "k", "AAPL", "1min", False, _night_bars(), _basis("fmp", "AAPL"), False,
            phase=clock.market_phase(), base_ttl=90,
        )
        assert env["complete"] is complete
        judged = await svc._series_clock("AAPL", "1min", False, "fmp", "fmp")
        assert judged.regular_only is complete

    @pytest.mark.asyncio
    async def test_a_series_refilled_under_the_lock_is_judged_on_its_own_publishers_clock(
        self, _intraday_night, monkeypatch,
    ):
        from src.server.services.cache import intraday_cache_service as ics

        svc, _ = _intraday_night
        stale = {"bars": _night_bars(), "header": {"publisher": "langalpha-data"}, "fetched_at": 0}
        fresh = {"bars": _night_bars(), "header": {"publisher": "fmp"}, "fetched_at": 0, "complete": True}
        reads = iter([("k", stale), ("k", fresh)])

        async def _find_cached(*_a, **_kw):
            return next(reads)

        async def _no_fetch(*_a, **_kw):
            raise AssertionError("the refilled series should be served")

        monkeypatch.setattr(svc, "_find_cached", _find_cached)
        monkeypatch.setattr(svc, "_fetch_and_store", _no_fetch)
        monkeypatch.setattr(ics, "window_covers", lambda *_a, **_kw: True)
        # The stale series is due a refetch; the refilled one is settled only
        # on a regular-only clock, which is what its publisher reads on.
        monkeypatch.setattr(
            ics, "_should_discard_envelope",
            lambda envelope, *, clock, **_kw: envelope is stale or not clock.regular_only,
        )
        result = await svc.get_stock_intraday("AAPL", "1min", live=True)
        assert (result.cached, result.header["publisher"]) == (True, "fmp")


    @pytest.mark.asyncio
    async def test_an_index_is_not_polled_overnight(self, _intraday_night):
        from src.data_client.instrument_clock import clock_for

        svc, cache = _intraday_night
        clock = clock_for("GSPC", True)
        env = await svc._store_fill(
            "k", "GSPC", "1min", True, _night_bars(), _basis("langalpha-data", "GSPC"), False,
            phase=clock.market_phase(), base_ttl=90,
        )
        assert (env["market_phase"], env["complete"], cache.ttls["k"]) == ("closed", True, int(11.5 * 3600))

    @pytest.mark.asyncio
    async def test_daily_keeps_the_listing_clock(self, _daily_svc):
        svc, _ = _daily_svc
        clock = await svc._series_clock("AAPL", "1day", False, "fmp", "fmp")
        assert clock.regular_only is False

    def test_the_delta_starts_at_the_last_bars_trading_date(self):
        from src.data_client.instrument_clock import clock_for
        from src.server.services.cache.intraday_cache_service import IntradayCacheService

        et = dt.timezone(dt.timedelta(hours=-5))
        night = [_bar(int(dt.datetime(2026, 12, 7, 22, m, tzinfo=et).timestamp() * 1000), 1.0) for m in (0, 1)]
        start = IntradayCacheService._delta_from(night, night[-1]["time"], clock_for("AAPL", False))
        assert start == "2026-12-08"
