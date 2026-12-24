"""What live ticks and the REST backfill under them do to a stored series'
lineage: which series take ticks, what the result states, and when its
revision moves."""

import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from market_protocol.enums import Tier

from src.server.app import market_data_ws as mod
from tests.unit.server.app.test_market_data_ws import _FlushStubCache, _flush_bar


class TestTickLineage:
    @staticmethod
    def _stated_envelope(key, tier, scope="composite", treatment="split_adjusted"):
        from src.data_client.normalize import SeriesBasis, ref_for_key, stated_lineage

        stated = stated_lineage({"price_treatment": treatment, "tier": tier, "feed_scope": scope})
        return mod._build_envelope(
            [_flush_bar(1000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m",
            basis=SeriesBasis.of("acme", ref_for_key("AAPL.XNAS"), stated),
        )

    @staticmethod
    def _wire(monkeypatch, cache):
        from src.server.services.cache.intraday_cache_service import IntradayCacheService

        monkeypatch.setattr(mod, "get_cache_client", lambda: cache)
        svc = Mock()
        svc._get_refresh_lock = Mock(return_value=asyncio.Lock())
        monkeypatch.setattr(IntradayCacheService, "get_instance", Mock(return_value=svc))

    @pytest.mark.asyncio
    async def test_live_ticks_carry_the_live_feeds_tier_and_scope(self, monkeypatch):
        """The series keeps the treatment it stated; once live ticks are on it
        its freshness is the live feed's, not the old statement's."""
        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache({key: self._stated_envelope(key, "delayed_15m")})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)])

        header = cache.written(key)["header"]
        assert (header["publisher"], header["price_treatment"]) == ("acme", "split_adjusted")
        assert (header["tier"], header["feed_scope"]) == ("realtime", "composite")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stored", [True, False])
    async def test_ticks_of_the_series_own_tier_state_nothing(self, monkeypatch, stored):
        """Ticks of the tier a series already resolves to, on a series that
        states nothing (or on a key holding none), write the header as
        before: they restate nothing the series' publisher declares."""
        from src.data_client.normalize import SeriesBasis, ref_for_key

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        plain = mod._build_envelope(
            [_flush_bar(1000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m",
            basis=SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS")),
        )
        cache = _FlushStubCache({key: plain} if stored else {})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)], Tier.REALTIME)

        header = cache.written(key)["header"]
        assert "stated" not in header
        assert header["tier"] == "realtime"
        assert header["publisher"] == ("fmp" if stored else "langalpha-data")

    @pytest.mark.asyncio
    async def test_ticks_of_a_delayed_subscription_state_their_tier(self, monkeypatch):
        """On a series that states nothing, delayed ticks state only the tier
        they change."""
        from src.data_client.normalize import SeriesBasis, ref_for_key

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache({key: mod._build_envelope(
            [_flush_bar(1000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m",
            basis=SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS")),
        )})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)], Tier.DELAYED_15M)

        header = cache.written(key)["header"]
        assert (header["tier"], header["stated"]) == ("delayed_15m", ["tier"])

    @pytest.mark.asyncio
    async def test_delayed_ticks_keep_their_label_when_they_replace_every_bar(self, monkeypatch):
        """A one-bar series a delayed subscription keeps updating: each flush
        replaces the only bar, and each is labelled delayed."""
        from src.data_client.normalize import SeriesBasis, ref_for_key

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache({key: mod._build_envelope(
            [_flush_bar(1000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m",
            basis=SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS")),
        )})
        self._wire(monkeypatch, cache)

        tiers = []
        for close in (101.0, 102.0, 103.0):
            await mod._flush_to_redis(key, [_flush_bar(1000, close=close)], Tier.DELAYED_15M)
            tiers.append(cache.written(key)["header"]["tier"])

        assert tiers == ["delayed_15m"] * 3

    @pytest.mark.asyncio
    async def test_an_index_s_ticks_are_labelled_delayed(self, monkeypatch):
        """Index sockets are delayed only: an index series of a publisher that
        declares it realtime states, once their ticks lead, that its newest
        bars are delayed."""
        from src.data_client.normalize import SeriesBasis, ref_for_key
        from src.server.services.cache._ohlcv_envelope import series_identity

        instrument_key, schema = series_identity("^GSPC", "1min", True)
        key = f"ohlcv:{instrument_key}:{schema}"
        cache = _FlushStubCache({key: mod._build_envelope(
            [_flush_bar(1000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key=instrument_key, schema=schema,
            basis=SeriesBasis.of("fmp", ref_for_key(instrument_key)),
        )})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)], Tier.DELAYED_15M)

        header = cache.written(key)["header"]
        assert (header["tier"], header["stated"]) == ("delayed_15m", ["tier"])

    @pytest.mark.asyncio
    async def test_no_live_tick_lands_on_an_end_of_day_series_after_its_data_key_lapsed(
        self, monkeypatch,
    ):
        """The key's last series was end of day: ticks after its data key
        lapsed are refused as they were while it was stored."""
        from src.data_client.normalize import SeriesBasis, ref_for_key
        from src.packs.finance.series_lineage import basis_record

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        eod = SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS"), self._statement("eod"))
        cache = _FlushStubCache({f"series-gen:{key}": 2, f"series-basis:{key}": basis_record(eod)})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)], Tier.REALTIME)

        assert key not in cache.store

    @staticmethod
    def _statement(tier, scope="composite", treatment="split_adjusted"):
        from src.data_client.normalize import stated_lineage

        return stated_lineage({"price_treatment": treatment, "tier": tier, "feed_scope": scope})

    @pytest.mark.asyncio
    async def test_no_live_tick_lands_on_a_series_of_another_treatment(self, monkeypatch):
        """The live feed declares split-adjusted bars: a series stating raw
        bars of the same equity takes none of its ticks."""
        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache({key: self._stated_envelope(key, "realtime", treatment="raw")})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)])

        assert cache.sets == []

    @pytest.mark.asyncio
    async def test_ticks_after_a_lapse_join_the_series_the_key_held(self, monkeypatch):
        """The data key lapsed between ticks: the ticks start the key again
        on the publisher and generation of the series it held."""
        from src.data_client.normalize import SeriesBasis, ref_for_key
        from src.packs.finance.series_lineage import basis_record

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache({
            f"series-gen:{key}": 4,
            f"series-basis:{key}": basis_record(SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS"))),
        })
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)])

        header = cache.written(key)["header"]
        assert (header["publisher"], header["revision"]) == ("fmp", 4)

    @pytest.mark.asyncio
    async def test_ticks_of_a_delayed_subscription_are_labelled_delayed(self, monkeypatch):
        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache({key: self._stated_envelope(key, "realtime")})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)], Tier.DELAYED_15M)

        assert cache.written(key)["header"]["tier"] == "delayed_15m"

    @pytest.mark.asyncio
    async def test_ticks_the_series_has_passed_leave_its_statement(self, monkeypatch):
        """A REST refresh overtook the buffered ticks: none enters the series,
        so the live feed's tier and scope do not either."""
        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache({key: self._stated_envelope(key, "delayed_15m")})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(500, close=99.0)])

        header = mod._parse_envelope(cache.store[key])["header"]
        assert (header["tier"], header["feed_scope"]) == ("delayed_15m", "composite")

    @pytest.mark.asyncio
    async def test_no_live_tick_lands_on_one_venues_series(self, monkeypatch):
        """The live feed is the consolidated tape: its ticks do not compare
        with bars of one venue, so they are not merged into such a series."""
        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache({key: self._stated_envelope(key, "delayed_15m", scope="venue")})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)])

        assert cache.sets == []

    @pytest.mark.asyncio
    async def test_no_live_tick_lands_on_an_end_of_day_series(self, monkeypatch):
        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cache = _FlushStubCache({key: self._stated_envelope(key, "eod")})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)])

        assert cache.sets == []

    async def _backfill(self, monkeypatch, tier, scope=None, publisher=None, stored=None):
        import src.data_client as data_client
        from src.data_client.base import SeriesFetch
        from src.data_client.normalize import stated_lineage

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        ticks = mod._build_envelope(
            [_flush_bar(5000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m", publisher=mod._WS_SOURCE,
            revision=2,
        )
        cache = _FlushStubCache({key: stored or ticks})
        self._wire(monkeypatch, cache)
        provider = Mock()
        provider.get_intraday_with_source = AsyncMock(return_value=SeriesFetch(
            [_flush_bar(1000), _flush_bar(2000)], "acme", False,
            stated_lineage({"tier": tier, "feed_scope": scope, "publisher": publisher}),
        ))

        async def _provider():
            return provider

        monkeypatch.setattr(data_client, "get_market_data_provider", _provider)
        mod._backfill_in_progress.add(key)
        await mod._backfill_from_rest(key, "AAPL", "stock", "1min")
        mod._backfill_done.pop(key, None)
        return cache.written(key)

    @pytest.mark.asyncio
    async def test_a_backfill_stating_end_of_day_takes_no_live_ticks(self, monkeypatch):
        written = await self._backfill(monkeypatch, "eod")

        assert [b["time"] for b in written["bars"]] == [1000, 2000]
        assert (written["header"]["publisher"], written["header"]["tier"]) == ("acme", "eod")
        # A chart merging deltas never deletes the live bar it drew, so only a
        # new revision takes it off.
        assert written["header"]["revision"] == 3

    @pytest.mark.asyncio
    async def test_a_backfill_of_one_venue_takes_no_live_ticks(self, monkeypatch):
        written = await self._backfill(monkeypatch, "realtime", scope="venue")

        assert [b["time"] for b in written["bars"]] == [1000, 2000]
        assert (written["header"]["feed_scope"], written["header"]["revision"]) == ("venue", 3)

    @pytest.mark.asyncio
    async def test_a_backfill_takes_no_newer_bars_from_a_cached_series_they_do_not_compare_with(
        self, monkeypatch,
    ):
        """The cached tail is ticks only on a series ticks may land on: one
        venue's series, answered here by an older composite fill, keeps its
        bars out of the fill, and dropping them moves the revision."""
        from src.data_client.normalize import SeriesBasis, ref_for_key, stated_lineage

        venue = mod._build_envelope(
            [_flush_bar(5000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m", revision=2,
            basis=SeriesBasis.of("carrier", ref_for_key("AAPL.XNAS"), stated_lineage(
                {"price_treatment": "raw", "tier": "realtime", "feed_scope": "venue"},
            )),
        )
        written = await self._backfill(monkeypatch, "realtime", stored=venue)

        assert [b["time"] for b in written["bars"]] == [1000, 2000]
        assert (written["header"]["publisher"], written["header"]["revision"]) == ("acme", 3)

    @pytest.mark.asyncio
    async def test_a_live_backfill_keeps_the_ticks_and_the_revision(self, monkeypatch):
        # The ticks joined acme's series after its data key lapsed.
        ticks = mod._build_envelope(
            [_flush_bar(5000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m", publisher="acme", revision=2,
        )
        written = await self._backfill(monkeypatch, "realtime", stored=ticks)

        assert [b["time"] for b in written["bars"]] == [1000, 2000, 5000]
        assert written["header"]["revision"] == 2

    @pytest.mark.asyncio
    async def test_a_backfill_under_the_feeds_own_series_is_another_publishers(self, monkeypatch):
        # A key that only ever held the live feed's ticks: the REST base keeps
        # them, and moves the revision once, as the publisher moved.
        written = await self._backfill(monkeypatch, "realtime")

        assert [b["time"] for b in written["bars"]] == [1000, 2000, 5000]
        assert (written["header"]["publisher"], written["header"]["revision"]) == ("acme", 3)

    @pytest.mark.asyncio
    async def test_a_backfill_naming_another_publisher_drops_the_ticks_with_a_revision(
        self, monkeypatch,
    ):
        written = await self._backfill(monkeypatch, "realtime", publisher="other")

        assert [b["time"] for b in written["bars"]] == [1000, 2000]
        assert written["header"]["revision"] == 3

    @pytest.mark.asyncio
    async def test_no_live_tick_lands_on_another_publishers_series(self, monkeypatch):
        """The tick feed states no publisher; a series that names one other
        than the chain entry that filled it takes none of its ticks."""
        from src.data_client.normalize import SeriesBasis, StatedLineage, ref_for_key

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        existing = mod._build_envelope(
            [_flush_bar(1000)], "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m",
            basis=SeriesBasis.of("carrier", ref_for_key("AAPL.XNAS"), StatedLineage(publisher="acme")),
        )
        cache = _FlushStubCache({key: existing})
        self._wire(monkeypatch, cache)

        await mod._flush_to_redis(key, [_flush_bar(2000, close=101.0)])

        assert cache.sets == []


    @pytest.mark.asyncio
    async def test_a_backfill_that_rebuilds_keeps_none_of_the_old_series_tail(self, monkeypatch):
        """The REST bars move final history, ending before the cached
        series' newest bar: that bar is of the history they replace."""
        from src.data_client.normalize import SeriesBasis, ref_for_key

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cached = [_flush_bar(1000, 100.0), _flush_bar(2000, 101.0), _flush_bar(3000, 102.0)]
        cache = _FlushStubCache({key: mod._build_envelope(
            cached, "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m",
            basis=SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS")),
        )})
        self._wire(monkeypatch, cache)
        provider = Mock()
        provider.get_intraday_with_source = AsyncMock(
            return_value=([_flush_bar(1000, 50.0), _flush_bar(2000, 50.5)], "fmp", False),
        )
        monkeypatch.setattr("src.data_client.get_market_data_provider", AsyncMock(return_value=provider))

        await mod._backfill_from_rest(key, "AAPL", "stock", "1min")

        written = cache.written(key)
        assert [b["time"] for b in written["bars"]] == [1000, 2000]
        assert written["header"]["revision"] == 1

    @pytest.mark.asyncio
    async def test_the_hole_a_rebuilding_backfill_leaves_closes_on_the_next_read(self, monkeypatch):
        """The backfill's REST bars moved history and lag the cached tail, so
        it kept none of it; ticks then land after a hole. Ticks keep the
        series fresh, but the next read fetches it whole and the hole closes."""
        from src.data_client.normalize import SeriesBasis, ref_for_key
        from src.server.services.cache import intraday_cache_service as ics

        key = "ohlcv:AAPL.XNAS:ohlcv-1m"
        cached = [_flush_bar(t, 100.0) for t in (1000, 2000, 3000, 4000)]
        cache = _FlushStubCache({key: mod._build_envelope(
            cached, "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key="AAPL.XNAS", schema="ohlcv-1m", window=mod.fetch_window(None),
            basis=SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS")),
        )})
        monkeypatch.setattr(mod, "get_cache_client", lambda: cache)
        monkeypatch.setattr(ics, "get_cache_client", lambda: cache)
        rest = Mock()
        rest.get_intraday_with_source = AsyncMock(
            return_value=([_flush_bar(1000, 50.0), _flush_bar(2000, 50.0)], "fmp", False),
        )
        monkeypatch.setattr("src.data_client.get_market_data_provider", AsyncMock(return_value=rest))
        ics.IntradayCacheService._instance = None
        svc = ics.IntradayCacheService.get_instance()

        await mod._backfill_from_rest(key, "AAPL", "stock", "1min")
        await mod._flush_to_redis(key, [_flush_bar(5000, 51.0)])
        assert [b["time"] for b in cache.written(key)["bars"]] == [1000, 2000, 5000]

        whole = [_flush_bar(t, 50.0) for t in (1000, 2000, 3000, 4000, 5000)]
        monkeypatch.setattr(svc, "_fetch_chain", AsyncMock(return_value=(whole, "fmp", False)))
        monkeypatch.setattr(svc, "_fetch_from", AsyncMock(return_value=(whole, "fmp", False)))
        # Otherwise fresh: nothing but the hole asks for a fetch.
        for name in ("_is_stale_date", "is_watermark_stale", "_needs_refresh"):
            monkeypatch.setattr(ics, name, lambda *_a, **_k: False)
        result = await svc.get_stock_intraday("AAPL", "1min")
        ics.IntradayCacheService._instance = None

        assert [b["time"] for b in result.data] == [1000, 2000, 3000, 4000, 5000]


class TestUntilRestCoversIt:
    """What a series keeps until a REST read covers it: the newest final bar
    REST gave (the anchor), the hole a backfill left, and the basis of a
    live tail a REST base keeps."""

    _KEY = "ohlcv:AAPL.XNAS:ohlcv-1m"
    # The holes below are made by a source serving every session, so only
    # REST bars spanning one, or its age, end it.
    _ALL_HOURS = "acme"

    @staticmethod
    def _rest(monkeypatch, bars, publisher="fmp"):
        rest = Mock()
        rest.get_intraday_with_source = AsyncMock(return_value=(bars, publisher, False))
        monkeypatch.setattr("src.data_client.get_market_data_provider", AsyncMock(return_value=rest))
        return rest

    @staticmethod
    def _plain(bars, instrument_key="AAPL.XNAS", publisher="fmp", **kw):
        from src.data_client.normalize import SeriesBasis, ref_for_key

        return mod._build_envelope(
            bars, "open", complete=False, stored_ttl=30, truncated=False,
            instrument_key=instrument_key, schema="ohlcv-1m", window=mod.fetch_window(None),
            basis=SeriesBasis.of(publisher, ref_for_key(instrument_key)), **kw,
        )

    async def _holed(self, monkeypatch, wire=True, times=(1000, 2000, 3000, 4000, 5000), source=_ALL_HOURS):
        """A backfill whose REST bars moved history and lag the cached tail
        drops it (the ticks at the third and fourth time), and a tick lands
        after."""
        cache = _FlushStubCache({self._KEY: self._plain([_flush_bar(t) for t in times[:4]], publisher=source)})
        if wire:
            TestTickLineage._wire(monkeypatch, cache)
        else:
            monkeypatch.setattr(mod, "get_cache_client", lambda: cache)
        self._rest(monkeypatch, [_flush_bar(times[0], 50.0), _flush_bar(times[1], 50.0)], source)
        await mod._backfill_from_rest(self._KEY, "AAPL", "stock", "1min")
        mod._backfill_done.pop(self._KEY, None)
        await mod._flush_to_redis(self._KEY, [_flush_bar(times[4], 51.0)])
        assert cache.written(self._KEY)["refetch"][:2] == (times[1], times[3])
        return cache

    def _reading(self, monkeypatch, cache, answer, source=_ALL_HOURS, stated=None):
        """The intraday service over *cache*, every whole fetch answering
        *answer* from *source* (stating *stated*), with nothing but a hole
        asking for a fetch; returns it and the list of its fetches."""
        from src.data_client.base import SeriesFetch
        from src.server.services.cache import intraday_cache_service as ics

        ics.IntradayCacheService._instance = None
        monkeypatch.setattr(ics, "get_cache_client", lambda: cache)
        svc = ics.IntradayCacheService.get_instance()
        calls = []

        async def _answer(*_a, **_k):
            calls.append(1)
            return SeriesFetch([dict(b) for b in answer], source, False, stated)

        monkeypatch.setattr(svc, "_fetch_chain", _answer)
        monkeypatch.setattr(svc, "_fetch_from", _answer)
        for name in ("_is_stale_date", "is_watermark_stale", "_needs_refresh"):
            monkeypatch.setattr(ics, name, lambda *_a, **_k: False)
        return svc, calls

    @pytest.mark.asyncio
    async def test_a_backfill_ending_before_the_hole_leaves_it_marked(self, monkeypatch):
        """A second backfill, whose REST bars stop where the first one's did,
        keeps the ticks after the hole: the hole is still there."""
        cache = await self._holed(monkeypatch)
        self._rest(monkeypatch, [_flush_bar(1000, 50.0), _flush_bar(2000, 50.0)], self._ALL_HOURS)

        await mod._backfill_from_rest(self._KEY, "AAPL", "stock", "1min")
        mod._backfill_done.pop(self._KEY, None)

        written = cache.written(self._KEY)
        assert [b["time"] for b in written["bars"]] == [1000, 2000, 5000]
        assert written["refetch"]

    @pytest.mark.asyncio
    async def test_a_backfill_dropping_a_later_tail_keeps_the_hole_it_left_open(self, monkeypatch):
        """A second backfill whose REST bars start after the first hole, and
        drop the ticks after them, marks a hole over both: no fetch has
        given the bars at 3000 and 4000."""
        cache = await self._holed(monkeypatch)
        await mod._flush_to_redis(self._KEY, [_flush_bar(7000, 52.0)])
        self._rest(monkeypatch, [_flush_bar(t, 49.0) for t in (5000, 6000)], self._ALL_HOURS)

        await mod._backfill_from_rest(self._KEY, "AAPL", "stock", "1min")
        mod._backfill_done.pop(self._KEY, None)

        written = cache.written(self._KEY)
        assert ([b["time"] for b in written["bars"]], written["refetch"][:2]) == ([5000, 6000], (2000, 7000))

    @pytest.mark.asyncio
    async def test_a_backfill_spanning_the_hole_closes_it(self, monkeypatch):
        cache = await self._holed(monkeypatch)
        self._rest(monkeypatch, [_flush_bar(t, 50.0) for t in (1000, 2000, 3000, 4000)], self._ALL_HOURS)

        await mod._backfill_from_rest(self._KEY, "AAPL", "stock", "1min")
        mod._backfill_done.pop(self._KEY, None)

        written = cache.written(self._KEY)
        assert [b["time"] for b in written["bars"]] == [1000, 2000, 3000, 4000, 5000]
        assert not written["refetch"]

    @pytest.mark.asyncio
    async def test_a_lagging_fill_leaves_the_hole_marked(self, monkeypatch):
        """The next read fetches whole, but the answer still ends before the
        hole and the fill keeps the ticks after it: the read after fetches
        again."""
        from src.server.services.cache import intraday_cache_service as ics

        cache = await self._holed(monkeypatch, wire=False)
        svc, _ = self._reading(monkeypatch, cache, [_flush_bar(1000, 50.0), _flush_bar(2000, 50.0)])
        try:
            result = await svc.get_stock_intraday("AAPL", "1min")
        finally:
            ics.IntradayCacheService._instance = None

        assert [b["time"] for b in result.data] == [1000, 2000, 5000]
        assert cache.written(self._KEY)["refetch"]

    @pytest.mark.asyncio
    async def test_ticks_after_a_lapse_leave_the_rest_anchor(self, monkeypatch):
        """The data key lapsed; ticks then hold minute after minute, more of
        them final than the anchor keeps. REST history moved meanwhile, and
        the refill still finds it moved against the last final bar REST
        gave, which no tick pushed out."""
        from src.data_client.normalize import SeriesBasis, ref_for_key
        from src.packs.finance.series_lineage import basis_record

        record = {
            **basis_record(SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS"))),
            "anchor": [{"time": 2000, "open": 100.0, "close": 100.0}], "newest": 2000,
        }
        cache = _FlushStubCache({f"series-gen:{self._KEY}": 1, f"series-basis:{self._KEY}": record})
        TestTickLineage._wire(monkeypatch, cache)
        for t in range(3000, 10_000, 1000):
            await mod._flush_to_redis(self._KEY, [_flush_bar(t, 101.0)])
        assert cache.written(self._KEY)["header"]["revision"] == 1
        self._rest(monkeypatch, [_flush_bar(1000, 50.0), _flush_bar(2000, 50.0)])

        await mod._backfill_from_rest(self._KEY, "AAPL", "stock", "1min")
        mod._backfill_done.pop(self._KEY, None)

        assert cache.written(self._KEY)["header"]["revision"] == 2

    @pytest.mark.asyncio
    async def test_a_kept_delayed_tail_keeps_its_tier_under_a_realtime_publisher(self, monkeypatch):
        """An index's ticks are delayed by the feed's own declaration, so they
        state nothing; a REST base from a publisher declaring the index
        realtime keeps them as the series' newest bars, still delayed."""
        from src.server.services.cache._ohlcv_envelope import series_identity

        instrument_key, schema = series_identity("^GSPC", "1min", True)
        key = f"ohlcv:{instrument_key}:{schema}"
        cache = _FlushStubCache({key: self._plain([_flush_bar(5000)], instrument_key, mod._WS_SOURCE)})
        assert cache.store[key]["header"]["tier"] == "delayed_15m"
        TestTickLineage._wire(monkeypatch, cache)
        self._rest(monkeypatch, [_flush_bar(1000), _flush_bar(2000)])

        await mod._backfill_from_rest(key, "^GSPC", "index", "1min")
        mod._backfill_done.pop(key, None)

        header = cache.written(key)["header"]
        assert [b["time"] for b in cache.written(key)["bars"]] == [1000, 2000, 5000]
        assert (header["publisher"], header["tier"]) == ("fmp", "delayed_15m")

    @pytest.mark.asyncio
    async def test_a_backfill_every_write_beat_is_not_done(self, monkeypatch):
        """Another worker's writes landed before each of this backfill's: the
        REST history never landed, and the next first tick asks again."""
        cache = _FlushStubCache({self._KEY: self._plain([_flush_bar(5000)], publisher=mod._WS_SOURCE)})
        TestTickLineage._wire(monkeypatch, cache)
        self._rest(monkeypatch, [_flush_bar(1000), _flush_bar(2000)])
        monkeypatch.setattr(cache, "write_at_counters", AsyncMock(return_value=False))
        mod._backfill_done.pop(self._KEY, None)

        await mod._backfill_from_rest(self._KEY, "AAPL", "stock", "1min")

        assert self._KEY not in mod._backfill_done

    @pytest.mark.asyncio
    async def test_after_a_lapse_ticks_of_a_bar_readers_hold_final_land_nowhere(self, monkeypatch):
        """Readers of the generation hold 3000 as forming, so 2000 as final;
        once the data key lapsed a late tick of 2000 still moves nothing."""
        from src.data_client.normalize import SeriesBasis, ref_for_key
        from src.packs.finance.series_lineage import basis_record

        record = {**basis_record(SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS"))), "newest": 3000}
        cache = _FlushStubCache({f"series-gen:{self._KEY}": 1, f"series-basis:{self._KEY}": record})
        TestTickLineage._wire(monkeypatch, cache)

        await mod._flush_to_redis(self._KEY, [_flush_bar(2000, 150.0)])
        assert self._KEY not in cache.store

        await mod._flush_to_redis(self._KEY, [_flush_bar(2000, 150.0), _flush_bar(3000, 151.0)])
        assert [b["time"] for b in cache.written(self._KEY)["bars"]] == [3000]

    @pytest.mark.asyncio
    async def test_a_final_tick_the_flush_drops_leaves_its_tier(self, monkeypatch):
        """A delayed tick of a bar readers hold final merges nowhere, so the
        realtime tick that does merge labels the series."""
        from src.data_client.normalize import SeriesBasis, ref_for_key
        from src.packs.finance.series_lineage import basis_record

        record = {**basis_record(SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS"))), "newest": 3000}
        cache = _FlushStubCache({f"series-gen:{self._KEY}": 1, f"series-basis:{self._KEY}": record})
        TestTickLineage._wire(monkeypatch, cache)
        mod._take_pending(self._KEY)
        mod._requeue_pending(self._KEY, [_flush_bar(3000, 151.0)], Tier.REALTIME)
        mod._requeue_pending(self._KEY, [_flush_bar(2000, 150.0)], Tier.DELAYED_15M)

        await mod._flush_to_redis(self._KEY, *mod._take_pending(self._KEY))

        written = cache.written(self._KEY)
        assert ([b["time"] for b in written["bars"]], written["header"]["tier"]) == ([3000], "realtime")

    @pytest.mark.asyncio
    async def test_a_backfill_keeps_no_tail_an_earlier_rest_read_gave(self, monkeypatch):
        """An earlier REST read gave the cached bar at 3000: past the
        backfill's REST bars, it is not a tick but history they cannot
        check, so none is kept and the hole is marked."""
        from src.data_client.normalize import SeriesBasis, ref_for_key
        from src.packs.finance.series_lineage import basis_record

        record = {**basis_record(SeriesBasis.of("acme", ref_for_key("AAPL.XNAS"))), "reached": 3000}
        cache = _FlushStubCache({
            self._KEY: self._plain([_flush_bar(t) for t in (1000, 2000, 3000)], publisher="acme"),
            f"series-basis:{self._KEY}": record,
        })
        TestTickLineage._wire(monkeypatch, cache)
        self._rest(monkeypatch, [_flush_bar(1000), _flush_bar(2000)])

        await mod._backfill_from_rest(self._KEY, "AAPL", "stock", "1min")
        mod._backfill_done.pop(self._KEY, None)

        written = cache.written(self._KEY)
        assert [b["time"] for b in written["bars"]] == [1000, 2000]
        assert written["refetch"][:2] == (2000, 3000)

    @pytest.mark.asyncio
    async def test_a_hole_forces_one_whole_fetch_per_cooldown(self, monkeypatch):
        """The source lags the hole for as long as it is marked: a read in
        the cooldown after a whole fetch for it serves the stored series as
        it would with no hole marked, and the first read past it fetches
        whole once more, the hole still marked."""
        import time

        from src.server.services.cache import _ohlcv_envelope as env
        from src.server.services.cache import intraday_cache_service as ics

        now = [time.time()]
        monkeypatch.setattr(time, "time", lambda: now[0])
        cache = await self._holed(monkeypatch, wire=False)
        svc, calls = self._reading(monkeypatch, cache, [_flush_bar(1000, 50.0), _flush_bar(2000, 50.0)])
        served = []
        try:
            for _ in range(5):
                served.append([b["time"] for b in (await svc.get_stock_intraday("AAPL", "1min")).data])
                now[0] += 10
            assert len(calls) == 1
            now[0] += env.hole_cooldown("1min")
            await svc.get_stock_intraday("AAPL", "1min")
        finally:
            ics.IntradayCacheService._instance = None

        assert served == [[1000, 2000, 5000]] * 5
        assert len(calls) == 2
        assert cache.written(self._KEY)["refetch"]

    @pytest.mark.asyncio
    async def test_a_hole_ends_at_its_age(self, monkeypatch):
        """Past ``HOLE_MAX_AGE_S`` a read fetches nothing for the hole, and
        the next write drops the mark."""
        import time

        from src.server.services.cache import _ohlcv_envelope as env
        from src.server.services.cache import intraday_cache_service as ics

        now = [time.time()]
        monkeypatch.setattr(time, "time", lambda: now[0])
        cache = await self._holed(monkeypatch, wire=False)
        svc, calls = self._reading(monkeypatch, cache, [_flush_bar(1000, 50.0), _flush_bar(2000, 50.0)])
        now[0] += env.HOLE_MAX_AGE_S
        try:
            result = await svc.get_stock_intraday("AAPL", "1min")
        finally:
            ics.IntradayCacheService._instance = None
        await mod._flush_to_redis(self._KEY, [_flush_bar(6000, 52.0)])

        assert (calls, [b["time"] for b in result.data]) == ([], [1000, 2000, 5000])
        assert not cache.written(self._KEY)["refetch"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("start", "ended"), [("19:58", True), ("14:28", False)])
    async def test_a_regular_session_source_ends_only_a_hole_it_has_no_session_in(
        self, monkeypatch, start, ended,
    ):
        """A source whose bars stop at the regular session answers whole
        without the bars a backfill dropped: after the close (15:58 New York
        on) it has none to give, and the hole ends; inside the session
        (10:28 on) it lags, and the hole stays."""
        import datetime as dt

        from src.server.services.cache import intraday_cache_service as ics

        first = int(dt.datetime.fromisoformat(f"2026-03-10T{start}:00+00:00").timestamp() * 1000)
        times = tuple(first + i * 60_000 for i in range(5))
        cache = await self._holed(monkeypatch, wire=False, times=times, source="fmp")
        svc, calls = self._reading(
            monkeypatch, cache, [_flush_bar(times[0], 50.0), _flush_bar(times[1], 50.0)], source="fmp",
        )
        try:
            await svc.get_stock_intraday("AAPL", "1min")
        finally:
            ics.IntradayCacheService._instance = None

        assert len(calls) == 1
        assert bool(cache.written(self._KEY)["refetch"]) is not ended

    @pytest.mark.asyncio
    @pytest.mark.parametrize("batch", [False, True])
    async def test_a_failed_whole_fetch_for_a_hole_serves_the_stored_series_and_waits(self, monkeypatch, batch):
        """Every upstream attempt fails: the read serves the series it would
        have served with no hole marked, the attempt counts for the cooldown,
        and the hole stays marked."""
        from src.server.services.cache import intraday_cache_service as ics

        cache = await self._holed(monkeypatch, wire=False)
        svc, _ = self._reading(monkeypatch, cache, [])
        calls = []

        async def _down(*_a, **_k):
            calls.append(1)
            raise RuntimeError("upstream down")

        monkeypatch.setattr(svc, "_fetch_chain", _down)
        monkeypatch.setattr(svc, "_fetch_from", _down)

        async def read():
            if batch:
                results, errors, _ = await svc.get_batch_stocks(["AAPL"], "1min")
                return results.get("AAPL"), errors
            result = await svc.get_stock_intraday("AAPL", "1min")
            return result.data, result.error

        try:
            first = await read()
            second = await read()
        finally:
            ics.IntradayCacheService._instance = None

        served = [[b["time"] for b in data] for data, _ in (first, second)]
        assert served == [[1000, 2000, 5000]] * 2
        assert not first[1] and not second[1]
        assert len(calls) == 1
        hole = mod._parse_envelope(cache.store[self._KEY])["refetch"]
        assert hole is not None and hole.tried > 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("entry", "publisher"), [("langalpha-data-bars", "fmp"), ("fmp", None)])
    async def test_a_kept_series_keeps_a_hole_the_shorter_answer_has_no_session_in(
        self, monkeypatch, entry, publisher,
    ):
        """A shorter whole answer from a publisher stopping at the regular
        session leaves the stored all-hours series in place, so the hole
        after the close is still that series' to fill: it stays marked, its
        cooldown restarted."""
        import datetime as dt

        from src.data_client.normalize import stated_lineage
        from src.server.services.cache import intraday_cache_service as ics

        first = int(dt.datetime.fromisoformat("2026-03-10T19:58:00+00:00").timestamp() * 1000)
        times = tuple(first + i * 60_000 for i in range(5))
        cache = await self._holed(monkeypatch, wire=False, times=times)
        svc, calls = self._reading(
            monkeypatch, cache, [_flush_bar(times[1], 50.0)], source=entry,
            stated=stated_lineage({"publisher": publisher}) if publisher else None,
        )
        try:
            await svc.get_stock_intraday("AAPL", "1min")
        finally:
            ics.IntradayCacheService._instance = None

        stored = mod._parse_envelope(cache.store[self._KEY])
        assert len(calls) == 1
        assert [b["time"] for b in stored["bars"]] == [times[0], times[1], times[4]]
        assert stored["refetch"] is not None and stored["refetch"].tried > 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("entry", "publisher", "ended"), [
        ("langalpha-data", "fmp", True), ("fmp", "acme", False),
    ])
    async def test_whether_a_source_has_a_session_goes_by_the_publisher_it_states(
        self, monkeypatch, entry, publisher, ended,
    ):
        """A whole answer without the bars a backfill dropped after the close
        ends the hole when the publisher it states stops at the regular
        session, whichever chain entry carried it, and only then."""
        import datetime as dt

        from src.data_client.normalize import stated_lineage
        from src.server.services.cache import intraday_cache_service as ics

        first = int(dt.datetime.fromisoformat("2026-03-10T19:58:00+00:00").timestamp() * 1000)
        times = tuple(first + i * 60_000 for i in range(5))
        cache = await self._holed(monkeypatch, wire=False, times=times, source=entry)
        svc, calls = self._reading(
            monkeypatch, cache, [_flush_bar(times[0], 50.0), _flush_bar(times[1], 50.0)],
            source=entry, stated=stated_lineage({"publisher": publisher}),
        )
        try:
            await svc.get_stock_intraday("AAPL", "1min")
        finally:
            ics.IntradayCacheService._instance = None

        assert len(calls) == 1
        assert bool(cache.written(self._KEY)["refetch"]) is not ended
