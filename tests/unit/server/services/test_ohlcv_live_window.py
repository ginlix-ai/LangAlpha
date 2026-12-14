"""The window a live OHLCV series holds.

One live key serves every window of an instrument. The first chart to fill it
must not decide the history every later chart sees: a request is served from
the stored series only when its window covers the request's start, and a fill
extends the stored series instead of narrowing it.
"""

import datetime as dt
from unittest.mock import AsyncMock

import pytest

from src.server.services.cache import _series_cache_core as mod
from tests.unit.server.services import test_series_cache_core as core
from src.data_client.instrument_clock import clock_for
from tests.unit.server.services.test_series_cache_core import _DAY_MS, _DAYS, _ClosedClock, _bar

_US = clock_for("AAPL", False)

_daily_svc = core._daily_svc
_intraday_night = core._intraday_night


@pytest.fixture
def _closed_daily(_daily_svc, monkeypatch):
    """The daily service on a closed venue, with a chain that answers each
    start from five sessions of fmp bars (06-23 onward when no start is given)."""
    from src.server.services.cache import daily_cache_service as dcs

    svc, cache = _daily_svc
    clock = _ClosedClock()
    monkeypatch.setattr(mod, "clock_for", lambda *a, **k: clock)
    monkeypatch.setattr(mod, "series_clock", lambda *a, **k: clock)
    monkeypatch.setattr(dcs, "clock_for", lambda *a, **k: clock)
    history = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
    calls: list = []

    async def _fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id):
        calls.append(from_date)
        start = from_date or "2026-06-23"
        return [b for b in history if _day(b) >= start], "fmp", False

    async def _fetch_from(provider, publisher, symbol, interval, from_date, to_date, is_index, user_id):
        return await svc._fetch_chain(provider, symbol, interval, from_date, to_date, is_index, user_id)

    monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    return svc, cache, calls

@pytest.fixture
def _fmp_heads_the_chain(_closed_daily, monkeypatch):
    """The chain fmp heads, yfinance standing in for it."""
    svc = _closed_daily[0]

    class _Chain:
        @staticmethod
        def source_names_for(symbol, capability, **_kw):
            return ["fmp", "yfinance"]

    async def _provider():
        return _Chain()

    monkeypatch.setattr(svc, "_provider", _provider)


def _day(bar) -> str:
    return dt.datetime.fromtimestamp(bar["time"] / 1000, dt.timezone.utc).date().isoformat()


def _days(result) -> list:
    return [_day(b) for b in result.data]


class TestLiveWindow:
    @pytest.mark.asyncio
    async def test_a_short_window_does_not_cut_a_later_longer_one(self, _closed_daily):
        svc, cache, calls = _closed_daily

        short = await svc.get_stock_daily("AAPL", from_date="2026-06-25")
        assert _days(short) == ["2026-06-25", "2026-06-26"]

        full = await svc.get_stock_daily("AAPL")
        assert full.cached is False
        assert _days(full) == ["2026-06-23", "2026-06-24", "2026-06-25", "2026-06-26"]
        assert calls == ["2026-06-25", None]

    @pytest.mark.asyncio
    async def test_a_covered_window_is_served_cached_and_cut_to_its_start(self, _closed_daily):
        svc, cache, calls = _closed_daily

        await svc.get_stock_daily("AAPL", from_date="2026-06-22")
        later = await svc.get_stock_daily("AAPL", from_date="2026-06-25")

        assert later.cached is True
        assert _days(later) == ["2026-06-25", "2026-06-26"]
        assert calls == ["2026-06-22"]

    @pytest.mark.asyncio
    async def test_a_fill_extends_the_stored_series_instead_of_narrowing_it(self, _closed_daily):
        svc, cache, calls = _closed_daily

        await svc.get_stock_daily("AAPL", from_date="2026-06-22")
        full = await svc.get_stock_daily("AAPL")
        again = await svc.get_stock_daily("AAPL", from_date="2026-06-22")

        assert calls == ["2026-06-22", None]
        assert len(full.data) == 5
        assert again.cached is True and len(again.data) == 5
        assert cache.store["ohlcv:AAPL.XNAS:ohlcv-1d"]["window"] == {"from": "2026-06-22", "default": True}

    @pytest.mark.asyncio
    async def test_another_publishers_history_is_never_spliced_in(self, _closed_daily, monkeypatch):
        svc, cache, calls = _closed_daily
        key = "ohlcv:AAPL.XNAS:ohlcv-1d"
        await svc.get_stock_daily("AAPL", from_date="2026-06-22")

        async def _yfinance(provider, symbol, interval, from_date, to_date, is_index, user_id):
            return [_bar(t, 200.0) for t in _DAYS[2:] + [_DAYS[-1] + _DAY_MS]], "yfinance", False

        monkeypatch.setattr(svc, "_fetch_chain", _yfinance)
        full = await svc.get_stock_daily("AAPL")

        assert [b["close"] for b in full.data] == [200.0] * 4
        assert cache.store[key]["window"] == {"from": None, "default": True}

    @pytest.mark.asyncio
    async def test_an_empty_answer_for_a_wider_window_keeps_the_series(
        self, _closed_daily, monkeypatch,
    ):
        """A start past a provider's lookback cap answers nothing; the warm
        series must keep serving instead of being replaced by an empty one."""
        svc, cache, calls = _closed_daily
        key = "ohlcv:AAPL.XNAS:ohlcv-1d"
        await svc.get_stock_daily("AAPL")

        async def _nothing(provider, symbol, interval, from_date, to_date, is_index, user_id):
            calls.append(from_date)
            return [], "fmp", False

        monkeypatch.setattr(svc, "_fetch_chain", _nothing)
        wide = await svc.get_stock_daily("AAPL", from_date="2026-01-02")
        again = await svc.get_stock_daily("AAPL", from_date="2026-01-02")

        assert len(wide.data) == 4 and len(again.data) == 4
        assert wide.cached is False
        assert again.cached is True
        assert calls == [None, "2026-01-02", "2026-01-02"]  # the head, then the chain, once
        assert len(cache.store[key]["records"]) == 4
        assert cache.store[key]["window"] == {"from": "2026-01-02", "default": True}

    @pytest.mark.asyncio
    async def test_a_shorter_stand_in_for_a_wider_window_keeps_the_series(
        self, _closed_daily, monkeypatch,
    ):
        """The head answers nothing past its lookback cap and a fallback answers
        less history than the series holds: the series stays, unblended."""
        svc, cache, calls = _closed_daily
        await svc.get_stock_daily("AAPL")

        async def _head(provider, publisher, symbol, interval, from_date, to_date, is_index, user_id):
            return [], publisher, False

        async def _stand_in(provider, symbol, interval, from_date, to_date, is_index, user_id):
            return [_bar(t, 200.0) for t in _DAYS[3:]], "yfinance", False

        monkeypatch.setattr(svc, "_fetch_from", _head)
        monkeypatch.setattr(svc, "_fetch_chain", _stand_in)
        wide = await svc.get_stock_daily("AAPL", from_date="2026-01-02")

        assert [b["close"] for b in wide.data] == [101.0, 102.0, 103.0, 104.0]
        assert cache.store["ohlcv:AAPL.XNAS:ohlcv-1d"]["header"]["publisher"] == "fmp"
        assert cache.store["ohlcv:AAPL.XNAS:ohlcv-1d"]["window"]["from"] == "2026-01-02"

    @pytest.mark.asyncio
    async def test_a_shorter_fill_whose_own_publisher_moved_history_replaces_the_series(
        self, _closed_daily, monkeypatch,
    ):
        svc, cache, calls = _closed_daily
        await svc.get_stock_daily("AAPL")

        async def _split(provider, publisher, symbol, interval, from_date, to_date, is_index, user_id):
            return [_bar(t, 50.0) for t in _DAYS[3:]], "fmp", False

        monkeypatch.setattr(svc, "_fetch_from", _split)
        wide = await svc.get_stock_daily("AAPL", from_date="2026-01-02")

        assert [b["close"] for b in wide.data] == [50.0, 50.0]
        assert cache.store["ohlcv:AAPL.XNAS:ohlcv-1d"]["header"]["revision"] == 1

    @pytest.mark.asyncio
    async def test_the_chain_head_replaces_a_stand_ins_longer_series(self, _closed_daily, _fmp_heads_the_chain, monkeypatch):
        """A stand-in filled the series during a head outage; the head's own
        answer replaces it even when it reaches less far back."""
        svc, cache, calls = _closed_daily

        async def _stand_in(provider, symbol, interval, from_date, to_date, is_index, user_id):
            return [_bar(t, 100.0) for t in _DAYS], "yfinance", False

        async def _head(provider, publisher, symbol, interval, from_date, to_date, is_index, user_id):
            return [_bar(t, 100.5) for t in _DAYS[3:]], "fmp", False

        monkeypatch.setattr(svc, "_fetch_chain", _stand_in)
        await svc.get_stock_daily("AAPL", from_date="2026-06-22")
        monkeypatch.setattr(svc, "_fetch_chain", _head)
        monkeypatch.setattr(svc, "_fetch_from", _head)
        await cache.set("pin:AAPL.XNAS:ohlcv-1d", {"publisher": "fmp"})
        wide = await svc.get_stock_daily("AAPL", from_date="2026-01-02")

        assert [b["close"] for b in wide.data] == [100.5, 100.5]
        assert cache.store["ohlcv:AAPL.XNAS:ohlcv-1d"]["header"]["publisher"] == "fmp"

    @pytest.mark.asyncio
    async def test_an_empty_head_answer_keeps_a_stand_ins_series(self, _closed_daily, _fmp_heads_the_chain, monkeypatch):
        svc, cache, calls = _closed_daily

        async def _stand_in(provider, symbol, interval, from_date, to_date, is_index, user_id):
            return [_bar(t, 100.0) for t in _DAYS], "yfinance", False

        async def _nothing(provider, *args):
            return [], "fmp", False

        monkeypatch.setattr(svc, "_fetch_chain", _stand_in)
        await svc.get_stock_daily("AAPL", from_date="2026-06-22")
        monkeypatch.setattr(svc, "_fetch_chain", _nothing)
        monkeypatch.setattr(svc, "_fetch_from", _nothing)
        wide = await svc.get_stock_daily("AAPL", from_date="2026-01-02")

        assert len(wide.data) == 5
        assert cache.store["ohlcv:AAPL.XNAS:ohlcv-1d"]["header"]["publisher"] == "yfinance"

    @pytest.mark.asyncio
    async def test_an_unpinned_empty_head_answer_claims_the_window(self, _closed_daily, _fmp_heads_the_chain, monkeypatch):
        """With no pin to read, the chain's empty answer named for its head is
        still the head's own, so the start is not asked for again."""
        svc, cache, calls = _closed_daily

        async def _nothing(provider, symbol, interval, from_date, to_date, is_index, user_id):
            calls.append(from_date)
            return [], "fmp", False

        await svc.get_stock_daily("AAPL")
        cache.store.pop("pin:AAPL.XNAS:ohlcv-1d", None)
        monkeypatch.setattr(svc, "_fetch_chain", _nothing)
        await svc.get_stock_daily("AAPL", from_date="2026-01-02")
        again = await svc.get_stock_daily("AAPL", from_date="2026-01-02")

        assert again.cached is True
        assert calls == [None, "2026-01-02"]

    @pytest.mark.asyncio
    async def test_an_empty_default_answer_never_claims_the_default_window(
        self, _closed_daily, monkeypatch,
    ):
        """The held bars sit inside the default window, so an empty answer for
        it is an upstream blip: the short series must not pass for the default."""
        svc, cache, calls = _closed_daily
        await svc.get_stock_daily("AAPL", from_date="2026-06-25")
        recover = svc._fetch_chain

        async def _blip(provider, symbol, interval, from_date, to_date, is_index, user_id):
            return [], "fmp", False

        monkeypatch.setattr(svc, "_fetch_chain", _blip)
        await svc.get_stock_daily("AAPL")
        monkeypatch.setattr(svc, "_fetch_chain", recover)
        full = await svc.get_stock_daily("AAPL")

        assert full.cached is False and len(full.data) == 4

    @pytest.mark.asyncio
    async def test_a_head_failure_keeps_the_series_without_claiming_the_window(
        self, _closed_daily, monkeypatch,
    ):
        """Only the head's own answer says it has nothing more; after it fails,
        a later request for the same start asks again."""
        svc, cache, calls = _closed_daily
        await svc.get_stock_daily("AAPL")

        async def _down(provider, publisher, symbol, interval, from_date, to_date, is_index, user_id):
            raise TimeoutError("head down")

        async def _stand_in(provider, symbol, interval, from_date, to_date, is_index, user_id):
            calls.append(from_date)
            return [_bar(t, 200.0) for t in _DAYS[3:]], "yfinance", False

        monkeypatch.setattr(svc, "_fetch_from", _down)
        monkeypatch.setattr(svc, "_fetch_chain", _stand_in)
        first = await svc.get_stock_daily("AAPL", from_date="2026-01-02")
        second = await svc.get_stock_daily("AAPL", from_date="2026-01-02")

        assert len(first.data) == 4 and second.cached is False
        assert calls == [None, "2026-01-02", "2026-01-02"]
        assert cache.store["ohlcv:AAPL.XNAS:ohlcv-1d"]["window"] == {"from": None, "default": True}

    @pytest.mark.asyncio
    async def test_a_truncated_series_refills_on_the_default_window_and_keeps_its_older_bars(
        self, _daily_svc, monkeypatch,
    ):
        """Asking again for a window that came back cut comes back cut again,
        so the refill takes the default window and keeps the older bars in front."""
        from src.server.services.cache._ohlcv_envelope import _build_envelope

        svc, cache = _daily_svc
        monkeypatch.setattr(mod, "clock_for", lambda *a, **k: _ClosedClock())
        monkeypatch.setattr(mod, "series_clock", lambda *a, **k: _ClosedClock())
        key = "ohlcv:AAPL.XNAS:ohlcv-1d"
        cache.store[key] = _build_envelope(
            [_bar(t, 100.0) for t in _DAYS[1:]], "closed", complete=False, stored_ttl=600,
            truncated=True, data_date="2026-06-26", instrument_key="AAPL.XNAS",
            schema="ohlcv-1d", publisher="fmp", window={"from": "2026-06-22", "default": False},
        )
        asked = []

        async def _fetch_from(provider, publisher, symbol, interval,
                              from_date, to_date, is_index, user_id):
            asked.append(from_date)
            return [_bar(t, 100.0) for t in _DAYS[2:]], publisher, False

        monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
        await svc._delta_refresh(key, "AAPL", "1day")

        stored = cache.store[key]
        assert asked == [None]
        assert [b["time"] for b in stored["records"]] == _DAYS[1:]
        assert stored["header"]["coverage"] == {"truncated": False}
        # The kept older bars are the cut answer: the window claims only the
        # whole days they hold, so a request for 06-22 asks again.
        assert stored["window"] == {"from": "2026-06-24", "default": True}

class TestExtendSeries:
    @staticmethod
    def _stored(bars, publisher="fmp", window=None):
        from src.server.services.cache._ohlcv_envelope import _build_envelope, _parse_envelope

        return _parse_envelope(_build_envelope(
            list(bars), "open", complete=False, stored_ttl=600, data_date="2026-06-26",
            instrument_key="AAPL.XNAS", schema="ohlcv-1d", publisher=publisher,
            window=window or {"from": "2026-06-23", "default": False},
        ))

    @staticmethod
    def _basis(source):
        from src.data_client.normalize import SeriesBasis, ref_for_key

        return SeriesBasis.of(source, ref_for_key("AAPL.XNAS"))

    def test_a_lagging_wider_answer_keeps_the_newer_stored_bars(self):
        from src.server.services.cache._ohlcv_envelope import extend_series

        stored = self._stored([_bar(t, 100.0) for t in _DAYS[1:]])
        merged, window = extend_series(stored, [_bar(t, 100.0) for t in _DAYS[:4]], self._basis("fmp"), "2026-06-22", clock=_US)

        assert [b["time"] for b in merged] == _DAYS
        assert window == {"from": "2026-06-22", "default": False}

    def test_a_fetch_from_the_forming_bar_never_carries_the_prefix_unchecked(self):
        from src.server.services.cache._ohlcv_envelope import extend_series

        stored = self._stored([_bar(t, 100.0) for t in _DAYS])
        merged, _ = extend_series(stored, [_bar(_DAYS[4], 50.0)], self._basis("fmp"), "2026-06-26", clock=_US)

        assert [b["time"] for b in merged] == [_DAYS[4]]

    def test_another_publishers_answer_takes_none_of_the_stored_window(self):
        from src.server.services.cache._ohlcv_envelope import extend_series

        stored = self._stored([_bar(t, 100.0) for t in _DAYS[2:]], window={"from": "2020-01-01", "default": False})
        merged, window = extend_series(stored, [_bar(t, 100.0) for t in _DAYS], self._basis("yfinance"), None, clock=_US)

        assert len(merged) == 5
        assert window == {"from": None, "default": True}


# At 03:00 UTC Tuesday the live-key floor is Monday. Hong Kong is trading
# Tuesday, as is New York through its Monday evening overnight session.
_MONDAY = "2026-12-07"
_TUESDAY = "2026-12-08"


def _overnight_bars():
    return core._night_bars() + [_bar(int(core._MON_NIGHT.timestamp() * 1000), 102)]


@pytest.fixture(params=["daily", "intraday"])
def _live_series(request, monkeypatch):
    if request.param == "daily":
        core._freeze_night(monkeypatch)
        svc, cache = request.getfixturevalue("_daily_svc")
        symbol = "0700.HK"
        clock = clock_for(symbol)
        bars = [
            _bar(clock.trading_day_start_ms(day), 100 + i)
            for i, day in enumerate((_MONDAY, _TUESDAY))
        ]
        return svc, cache, svc.get_stock_daily, symbol, bars
    svc, cache = request.getfixturevalue("_intraday_night")
    return svc, cache, svc.get_stock_intraday, "AAPL", _overnight_bars()


@pytest.mark.asyncio
async def test_bounded_metadata_is_independent_of_the_stored_tail(_live_series, monkeypatch):
    svc, cache, read, symbol, bars = _live_series
    answers = []
    for series in (bars[:-1], bars):
        cache.store.clear()

        fetch = AsyncMock(return_value=core._fetch(series, "langalpha-data", None))
        monkeypatch.setattr(svc, "_fetch_chain", fetch)
        result = await read(symbol, from_date=_MONDAY, to_date=_MONDAY)
        assert result.data == bars[:-1]
        answers.append((result.watermark, result.header["latest_trading_date"], result.complete))
    assert answers[0] == answers[1] == (bars[-2]["time"], _MONDAY, True)


@pytest.mark.asyncio
async def test_empty_bounded_window_has_no_tail(_live_series, monkeypatch):
    svc, cache, read, symbol, bars = _live_series
    for series in ([], bars[-1:]):
        cache.store.clear()
        fetch = AsyncMock(return_value=core._fetch(series, "langalpha-data", None))
        monkeypatch.setattr(svc, "_fetch_chain", fetch)
        result = await read(symbol, to_date=_MONDAY, live=False)
        assert not result.error and result.data == []
        assert result.watermark == result.header["watermark"] == 0
        assert result.header["latest_trading_date"] is None
        assert not result.complete
        assert result.end_trimmed == bool(series)


@pytest.mark.asyncio
@pytest.mark.parametrize("hit", [False, True])
async def test_live_window_ends_on_the_requested_trade_date(_live_series, monkeypatch, hit):
    svc, cache, read, symbol, bars = _live_series

    monkeypatch.setattr(svc, "_fetch_chain", AsyncMock(return_value=core._fetch(bars, "langalpha-data", None)))
    if hit:
        assert (await read(symbol)).data == bars
    result = await read(symbol, from_date=_MONDAY, to_date=_MONDAY)
    assert result.cached is hit
    assert result.data == bars[:-1]
    assert result.watermark == result.header["watermark"] == bars[-2]["time"]
    assert result.header["latest_trading_date"] == _MONDAY
    assert result.complete
    stored = cache.store[result.cache_key]
    assert stored["records"] == bars
    assert stored["header"]["watermark"] == bars[-1]["time"]
    assert stored["header"]["latest_trading_date"] == _TUESDAY
    today = await read(symbol, from_date=_MONDAY, to_date=_TUESDAY)
    assert today.cached and today.data == bars and not today.complete
    assert (await read(symbol, from_date=_MONDAY)).data == bars


@pytest.mark.asyncio
@pytest.mark.parametrize("hit", [False, True])
async def test_batch_ends_on_the_requested_trade_date(_intraday_night, monkeypatch, hit):
    svc, _ = _intraday_night
    bars = _overnight_bars()

    monkeypatch.setattr(svc, "_fetch_chain", AsyncMock(return_value=core._fetch(bars, "langalpha-data", None)))
    if hit:
        await svc.get_stock_intraday("AAPL")
    data, errors, stats = await svc.get_batch_stocks(["AAPL"], to_date=_MONDAY)
    assert not errors and stats["cache_hits"] == int(hit)
    assert data["AAPL"] == bars[:-1]


@pytest.mark.asyncio
async def test_bounded_fill_on_another_basis_serves_only_the_requested_days(_intraday_night, monkeypatch):
    svc, cache = _intraday_night
    held = _overnight_bars()
    key = svc._build_key("AAPL", "1min", None, None, False)
    await svc._store_fill(
        key, "AAPL", "1min", False, held, core._basis("acme"), False,
        phase="overnight", base_ttl=90, window={"from": _MONDAY, "default": False},
    )

    async def fetch(*args):
        return core._fetch([_bar(held[0]["time"], 50)], "acme", core._stated("raw", tier="realtime"))

    monkeypatch.setattr(svc, "_fetch_chain", fetch)
    monkeypatch.setattr(svc, "_fetch_from", fetch)
    result = await svc.get_stock_intraday("AAPL", from_date="2026-12-04", to_date=_MONDAY)
    assert not result.cached and not result.error
    assert cache.store[key]["records"] == held
    assert result.header["price_treatment"] == "split_adjusted"
    assert result.data == held[:-1]


@pytest.mark.asyncio
@pytest.mark.parametrize("batch", [False, True])
async def test_failed_repair_still_bounds_the_cached_answer(_intraday_night, monkeypatch, batch):
    from src.server.services.cache._ohlcv_envelope import mark_hole

    svc, cache = _intraday_night
    bars = _overnight_bars()
    key = svc._build_key("AAPL", "1min", None, None, False)
    await svc._store_fill(
        key, "AAPL", "1min", False, bars, core._basis("langalpha-data"), False,
        phase="overnight", base_ttl=90, window={"from": None, "default": True},
    )
    cache.store[key]["refetch"] = list(mark_hole(None, bars[1]["time"], bars[2]["time"]))
    repair = AsyncMock(side_effect=RuntimeError("unavailable"))
    monkeypatch.setattr(svc, "_fetch_and_store", repair)
    if batch:
        data, errors, _ = await svc.get_batch_stocks(["AAPL"], to_date=_MONDAY)
        assert not errors and data["AAPL"] == bars[:-1]
    else:
        result = await svc.get_stock_intraday("AAPL", to_date=_MONDAY)
        assert result.cached and result.data == bars[:-1]
        assert result.watermark == bars[-2]["time"]
    repair.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("daily", [False, True], ids=["intraday", "daily"])
@pytest.mark.parametrize("tier", ["delayed_15m", "realtime"])
async def test_bounded_session_waits_for_its_feed_after_rollover(request, monkeypatch, daily, tier):
    # Wednesday at 21:01 New York is already Thursday's session.
    evening = dt.datetime(2026, 12, 9, 21, tzinfo=_US.tz)
    monkeypatch.setattr(core, "_MON_NIGHT", evening + dt.timedelta(minutes=1))
    if daily:
        core._freeze_night(monkeypatch)
        svc, cache = request.getfixturevalue("_daily_svc")
        read = svc.get_stock_daily
    else:
        svc, cache = request.getfixturevalue("_intraday_night")
        read = svc.get_stock_intraday

    wednesday = "2026-12-09"
    bars = [_bar(_US.trading_day_start_ms(day), 100) for day in (_MONDAY, wednesday)]
    fetch = AsyncMock(return_value=core._fetch(bars, "langalpha-data", core._stated(tier=tier)))
    monkeypatch.setattr(svc, "_fetch_chain", fetch)
    early = await read("AAPL", to_date=wednesday)
    assert early.data == bars and early.header["tier"] == tier
    assert early.complete is (tier == "realtime")
    assert not cache.store[early.cache_key]["complete"]

    if not daily:
        data, errors, stats = await svc.get_batch_stocks(["AAPL"], to_date=wednesday)
        assert not errors and stats["cache_hits"] == 1 and data["AAPL"] == bars

    older = await read("AAPL", to_date=_MONDAY)
    assert older.data == bars[:1] and older.complete
    monkeypatch.setattr(core, "_MON_NIGHT", evening + dt.timedelta(minutes=15))
    settled = await read("AAPL", to_date=wednesday)
    assert settled.cached and settled.complete and settled.data == bars
    assert not cache.store[settled.cache_key]["complete"]
