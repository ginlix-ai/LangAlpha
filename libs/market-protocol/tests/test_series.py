"""build_series: the served unit, row hygiene, ordering, the header currency and adjustment factors."""

import json
import math
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from market_protocol import (
    PriceTreatment,
    Series,
    Tier,
    TradeStatus,
    adjusted_price,
    build_series,
    raw_price,
    served_display_decimals,
    served_display_unit,
    to_canonical,
    to_major_units,
)

T0 = 1_750_000_000_000
# Past float and int64 range: float() raises on it rather than returning inf.
HUGE = pytest.param(10**400, id="10**400")


def _row(ts=T0, **overrides):
    base = {"time": ts, "open": 100.0, "high": 110.0, "low": 90.0,
            "close": 105.0, "volume": 1000.0}
    base.update(overrides)
    return base


def _series(rows, ref=None, schema="ohlcv-1d", **kw):
    return build_series(
        rows,
        ref=ref or to_canonical("XYZ"),
        schema=schema,
        publisher="test",
        price_treatment=PriceTreatment.SPLIT_ADJUSTED,
        tier=Tier.DELAYED_15M,
        **kw,
    )


def _ts(series):
    return [r.ts_event for r in series.records]


class TestServedUnit:
    def test_gbx_rows_serve_in_pounds(self):
        series = _series([_row(vwap=102.0)], ref=to_canonical("ABC.L"))
        bar = series.records[0]
        assert (bar.open, bar.high, bar.low, bar.close, bar.vwap) == (1.0, 1.1, 0.9, 1.05, 1.02)
        assert bar.volume == 1000.0  # a share count, never scaled
        assert series.header.display_unit is None
        assert series.header.price_currency == "GBP"

    def test_an_index_on_a_pence_venue_serves_points(self):
        series = _series([_row()], ref=to_canonical("^FTSE.L"))
        assert series.records[0].close == 105.0
        assert series.header.display_decimals == 2

    def test_pence_divide_exactly(self):
        # Multiplying by 0.01 would serve 1.2345000000000002.
        bar = _series([_row(open=123.45, close=54.32)], ref=to_canonical("ABC.L")).records[0]
        assert (bar.open, bar.close) == (1.2345, 0.5432)

    def test_pence_shift_in_decimal_and_major_units_pass_untouched(self):
        # Binary math leaves noise: 120.65 * 0.01 is 1.2065000000000001, 122.1 / 100 is 1.2209999999999999.
        assert to_major_units(120.65, 2) == 1.2065
        bar = _series([_row(open=120.65, close=122.1)], ref=to_canonical("ABC.L")).records[0]
        assert (bar.open, bar.close) == (1.2065, 1.221)
        noisy = 0.1 + 0.2
        assert to_major_units(noisy, 0) is noisy

    def test_pence_keep_their_decimals_in_pounds(self):
        # GBP shows 2 places; a pence series served in pounds needs 2 more, or 54.32p shows as 0.54.
        assert _series([_row()], ref=to_canonical("ABC.L")).header.display_decimals == 4
        assert _series([_row()]).header.display_decimals == 2

    @pytest.mark.parametrize("spelling", ["ABC.L", "AAPL", "EURUSD=X"])
    def test_a_header_built_elsewhere_gets_the_same_decimals(self, spelling):
        ref = to_canonical(spelling)
        assert served_display_decimals(ref) == _series([_row()], ref=ref).header.display_decimals

    def test_major_unit_rows_pass_through(self):
        bar = _series([_row()]).records[0]
        assert (bar.open, bar.close) == (100.0, 105.0)

    @pytest.mark.parametrize(("unit", "served"), [("GBX", None), (None, None), ("USD", "USD")])
    def test_served_display_unit(self, unit, served):
        assert served_display_unit(unit) == served


class TestRowHygiene:
    @pytest.mark.parametrize("ts", [0, -1])
    def test_non_positive_timestamp_dropped(self, ts):
        assert _ts(_series([_row(ts=ts), _row()])) == [T0]

    @pytest.mark.parametrize("ts", [None, "bad", math.nan, math.inf, HUGE, True, False])
    def test_unreadable_timestamp_drops_only_its_row(self, ts):
        assert _ts(_series([_row(ts=ts), _row()])) == [T0]

    def test_missing_timestamp_drops_only_its_row(self):
        partial = _row()
        del partial["time"]
        assert _ts(_series([partial, _row(ts=T0 + 1)])) == [T0 + 1]

    def test_failing_ts_of_drops_only_its_row(self):
        def ts_of(row):
            if row["close"] == 0:
                raise ValueError("unparseable date")
            return row["time"]

        assert _ts(_series([_row(ts=T0 + 1, close=0), _row()], ts_of=ts_of)) == [T0]

    @pytest.mark.parametrize("field", ["open", "high", "low", "close"])
    @pytest.mark.parametrize("bad", [None, math.nan, math.inf, -math.inf, "n/a", HUGE, True, False])
    def test_unusable_price_drops_the_row(self, field, bad):
        series = _series([_row(ts=T0 + 1, **{field: bad}), _row()])
        assert _ts(series) == [T0]

    @pytest.mark.parametrize("field", ["open", "high", "low", "close"])
    def test_missing_price_drops_the_row(self, field):
        partial = _row(ts=T0 + 1)
        del partial[field]
        assert _ts(_series([partial, _row()])) == [T0]

    @pytest.mark.parametrize("bad", [None, math.nan, math.inf, HUGE, True])
    def test_non_finite_volume_and_vwap_become_null(self, bad):
        bar = _series([_row(volume=bad, vwap=bad)]).records[0]
        assert (bar.volume, bar.vwap) == (None, None)

    def test_negative_volume_is_null(self):
        assert _series([_row(volume=-1)]).records[0].volume is None

    def test_absent_volume_is_null(self):
        row = _row()
        del row["volume"]
        assert _series([row]).records[0].volume is None


class TestEnrichment:
    def test_trades_and_is_final_carried(self):
        bar = _series([_row(trades=17, is_final=True)]).records[0]
        assert (bar.trades, bar.is_final) == (17, True)

    def test_absent_enrichment_keeps_defaults(self):
        bar = _series([_row()]).records[0]
        assert (bar.trades, bar.is_final) == (None, False)

    @pytest.mark.parametrize("trades", [17.0, "17"])
    def test_integral_trades_accepted(self, trades):
        assert _series([_row(trades=trades)]).records[0].trades == 17

    @pytest.mark.parametrize("trades", [-1, 1.5, math.nan, math.inf, True, "n/a", HUGE])
    def test_unusable_trades_become_null(self, trades):
        assert _series([_row(trades=trades)]).records[0].trades is None

    def test_amount_carried_and_absent_by_default(self):
        bars = _series([_row(amount=105_000.0), _row(ts=T0 + 1, volume=0, amount=0)]).records
        assert [b.amount for b in bars] == [105_000.0, 0.0]
        assert _series([_row()]).records[0].amount is None
        assert "amount" not in _series([_row()]).to_wire()["records"][0]

    @pytest.mark.parametrize("bad", [-1.0, "x", True, math.nan, math.inf, HUGE])
    def test_an_unusable_amount_is_dropped_and_the_bar_kept(self, bad):
        bar = _series([_row(amount=bad)]).records[0]
        assert (bar.close, bar.amount) == (105.0, None)

    def test_pence_amount_serves_in_pounds(self):
        bar = _series([_row(amount=12_065.5)], ref=to_canonical("ABC.L")).records[0]
        assert (bar.close, bar.amount) == (1.05, 120.655)

    @pytest.mark.parametrize("is_final", [1, "true", "yes", None])
    def test_is_final_needs_a_real_bool(self, is_final):
        assert _series([_row(is_final=is_final)]).records[0].is_final is False


class TestOrdering:
    def test_rows_sorted_ascending(self):
        assert _ts(_series([_row(ts=T0 + 2), _row(ts=T0), _row(ts=T0 + 1)])) == [
            T0, T0 + 1, T0 + 2,
        ]

    def test_last_row_wins_on_a_repeated_timestamp(self):
        series = _series([
            _row(ts=T0, close=101.0),
            _row(ts=T0 + 1),
            _row(ts=T0, close=102.0),
        ])
        assert _ts(series) == [T0, T0 + 1]
        assert series.records[0].close == 102.0

    def test_unusable_repeat_keeps_the_earlier_row(self):
        series = _series([_row(close=101.0), _row(close=math.nan)])
        assert [r.close for r in series.records] == [101.0]

    def test_watermark_is_last_timestamp(self):
        assert _series([_row(ts=T0 + 5), _row(ts=T0)]).header.watermark == T0 + 5

    def test_empty_series_has_no_watermark(self):
        series = _series([])
        assert series.records == []
        assert series.header.watermark is None


class TestHeaderCurrency:
    def test_usd_quoted_fund_on_a_gbp_venue(self):
        # No seed quotes an XLON listing in USD yet; such a seed sets
        # price_currency and clears the pence unit, which this ref mirrors.
        ref = to_canonical("ABC.L").model_copy(
            update={"price_currency": "USD", "display_unit": None}
        )
        series = _series([_row()], ref=ref)
        assert series.records[0].close == 105.0
        assert (series.header.price_currency, series.header.display_unit) == ("USD", None)

    @pytest.mark.parametrize(("price_currency", "decimals"), [("USD", 2), ("JPY", 0)])
    def test_decimals_follow_the_served_currency(self, price_currency, decimals):
        ref = to_canonical("XYZ").model_copy(update={"price_currency": price_currency})
        header = _series([_row()], ref=ref).header
        assert (header.price_currency, header.display_decimals) == (price_currency, decimals)


class TestHeaderSchema:
    @pytest.mark.parametrize("spelling", ["ohlcv-1m", "1m", "1min"])
    def test_any_spelling_goes_out_canonical(self, spelling):
        assert _series([_row()], schema=spelling).header.schema_id == "ohlcv-1m"

    def test_an_unknown_schema_is_refused(self):
        with pytest.raises(ValueError, match="Unknown interval"):
            _series([_row()], schema="1week")


class TestAdjustmentFactors:
    def test_factors_and_basis_pass_through(self):
        series = _series(
            [_row(adj_factor=70.937, split_factor=56), _row(ts=T0 + 1, split_factor="224")],
            price_basis_date="2024-06-10", basis_factor=224,
        )
        first, second = series.records
        assert (first.adj_factor, first.split_factor) == (70.937, 56.0)
        assert (second.adj_factor, second.split_factor) == (None, 224.0)
        assert (series.header.price_basis_date, series.header.basis_factor) == ("2024-06-10", 224.0)

    def test_current_callers_get_no_factors(self):
        series = _series([_row()])
        assert (series.records[0].adj_factor, series.records[0].split_factor) == (None, None)
        assert (series.header.price_basis_date, series.header.basis_factor) == (None, None)
        assert "adj_factor" not in series.to_wire()["records"][0]
        assert "price_basis_date" not in series.to_wire()["header"]

    @pytest.mark.parametrize("bad", [0, -2.0, "x", True, math.nan, math.inf, HUGE])
    def test_an_unusable_factor_is_dropped_and_the_bar_kept(self, bad):
        bar = _series([_row(adj_factor=bad, split_factor=bad)]).records[0]
        assert (bar.close, bar.adj_factor, bar.split_factor) == (105.0, None, None)

    def test_pence_scaling_leaves_factors_alone(self):
        bar = _series([_row(adj_factor=3.0)], ref=to_canonical("ABC.L")).records[0]
        assert (bar.close, bar.adj_factor) == (1.05, 3.0)

    def test_an_invalid_basis_is_refused(self):
        with pytest.raises(ValueError, match="YYYY-MM-DD"):
            _series([_row()], price_basis_date="10/06/2024")

    def test_a_raw_series_carries_no_basis(self):
        series = build_series(
            [_row(split_factor=56)], ref=to_canonical("XYZ"), schema="ohlcv-1d", publisher="test",
            price_treatment=PriceTreatment.RAW, tier=Tier.EOD,
            price_basis_date="2024-06-10", basis_factor=224,
        )
        assert (series.header.price_basis_date, series.header.basis_factor) == (None, None)
        assert series.records[0].split_factor == 56.0


class TestTradeStatus:
    def test_carried_and_absent_by_default(self):
        rows = [_row(trade_status="trading"),
                _row(ts=T0 + 1, open=105.0, high=105.0, low=105.0, volume=0, trade_status="suspended")]
        assert [b.trade_status for b in _series(rows).records] == [TradeStatus.TRADING, TradeStatus.SUSPENDED]
        assert _series([_row()]).records[0].trade_status is None
        assert "trade_status" not in _series([_row()]).to_wire()["records"][0]

    @pytest.mark.parametrize("bad", ["closed", "SUSPENDED", 1, True, ["halted"]])
    def test_an_unknown_value_is_dropped_and_the_bar_kept(self, bad):
        bar = _series([_row(trade_status=bad)]).records[0]
        assert (bar.close, bar.trade_status) == (105.0, None)

    def test_a_bar_without_a_status_clears_the_series(self):
        rows = [_row(trade_status="trading"), _row(ts=T0 + 1, trade_status="closed"),
                _row(ts=T0 + 2)]
        series = _series(rows)
        assert len(series.records) == 3
        assert [b.trade_status for b in series.records] == [None, None, None]

    @pytest.mark.parametrize(
        "dropped",
        [_row(ts=T0 + 1, open=None, high=None, low=None, close=None, trade_status="suspended"),
         _row(ts="x", trade_status="trading"),
         _row(ts=T0 + 1, close=None, trade_status="closed")],
    )
    def test_a_dropped_row_with_a_status_clears_the_series(self, dropped):
        series = _series([_row(trade_status="trading"), dropped, _row(ts=T0 + 2, trade_status="trading")])
        assert _ts(series) == [T0, T0 + 2]
        assert [b.trade_status for b in series.records] == [None, None]

    def test_any_dropped_row_clears_the_series(self):
        # A row without a status would not have kept the promise either, and
        # its session is missing all the same.
        series = _series([_row(trade_status="trading"), _row(ts=T0 + 1, close=None),
                          _row(ts=T0 + 2, trade_status="suspended")])
        assert [b.trade_status for b in series.records] == [None, None]

    def test_a_revision_keeps_the_later_rows_status(self):
        series = _series([_row(trade_status="suspended"), _row(trade_status="trading")])
        assert [b.trade_status for b in series.records] == [TradeStatus.TRADING]


def _day(iso, tz="America/New_York"):
    # A bar's stamp in XYZ's zone by default: 00:00 of a daily bar's trade date.
    return int(datetime.fromisoformat(iso).replace(tzinfo=ZoneInfo(tz)).timestamp() * 1000)


class TestTradeStatusFrom:
    def _rows(self, *statuses):
        days = ["2013-11-05", "2013-11-06", "2013-11-07", "2013-11-08"]
        return [_row(ts=_day(d), trade_status=s) for d, s in zip(days, statuses, strict=False)]

    def _statuses(self, series):
        return [b.trade_status and b.trade_status.value for b in series.records]

    def test_the_rule_runs_from_the_date_on(self):
        series = _series(self._rows(None, None, "trading", "suspended"), trade_status_from="2013-11-07")
        assert self._statuses(series) == [None, None, "trading", "suspended"]
        assert series.header.trade_status_from == "2013-11-07"
        assert series.to_wire()["header"]["trade_status_from"] == "2013-11-07"

    def test_a_status_before_the_date_is_left_off_its_bar(self):
        series = _series(self._rows("trading", None, "trading", "trading"), trade_status_from="2013-11-07")
        assert self._statuses(series) == [None, None, "trading", "trading"]
        assert len(series.records) == 4

    def test_a_bar_from_the_date_without_a_status_clears_it_and_the_header_date(self):
        series = _series(self._rows(None, None, "trading", None), trade_status_from="2013-11-07")
        assert self._statuses(series) == [None] * 4
        assert series.header.trade_status_from is None
        assert "trade_status_from" not in series.to_wire()["header"]

    def test_a_row_dropped_before_the_date_clears_nothing(self):
        rows = [_row(ts=_day("2013-11-04"), close=None), *self._rows(None, None, "trading", "trading")]
        series = _series(rows, trade_status_from="2013-11-07")
        assert self._statuses(series) == [None, None, "trading", "trading"]

    @pytest.mark.parametrize("dropped", [_row(ts=_day("2013-11-11"), close=None), _row(ts="x")])
    def test_a_row_dropped_from_the_date_or_of_no_known_date_clears_the_series(self, dropped):
        rows = [*self._rows(None, None, "trading", "trading"), dropped]
        series = _series(rows, trade_status_from="2013-11-07")
        assert self._statuses(series) == [None] * len(series.records)
        assert series.header.trade_status_from is None

    def test_bars_all_before_the_date_keep_it_on_the_header(self):
        series = _series(self._rows("trading", "trading"), trade_status_from="2013-11-07")
        assert self._statuses(series) == [None, None]
        assert series.header.trade_status_from == "2013-11-07"

    def test_without_the_date_the_rule_covers_every_bar(self):
        series = _series(self._rows(None, None, "trading", "trading"))
        assert self._statuses(series) == [None] * 4
        assert series.header.trade_status_from is None

    def test_the_date_starts_at_its_overnight_open(self):
        # The evening of 12-08 from 21:00 New York is trade date 12-09's overnight session.
        rows = [_row(ts=_day("2026-12-08T15:00"), trade_status="trading"),
                _row(ts=_day("2026-12-08T21:00"), trade_status="trading"),
                _row(ts=_day("2026-12-09T10:00"), trade_status="trading")]
        series = _series(rows, schema="ohlcv-1h", trade_status_from="2026-12-09")
        assert self._statuses(series) == [None, "trading", "trading"]

    def test_the_date_is_an_iso_calendar_date(self):
        with pytest.raises(ValueError, match="YYYY-MM-DD"):
            _series(self._rows("trading"), trade_status_from="20131107")

    def test_a_date_object_works_and_any_other_type_is_a_value_error(self):
        series = _series(self._rows(None, None, "trading"), trade_status_from=date(2013, 11, 7))
        assert self._statuses(series) == [None, None, "trading"]
        assert series.to_wire()["header"]["trade_status_from"] == "2013-11-07"
        for bad in (20131107, datetime(2013, 11, 7)):
            with pytest.raises(ValueError, match="YYYY-MM-DD"):
                _series(self._rows("trading"), trade_status_from=bad)

    def test_a_date_before_the_first_bar_covers_every_bar(self):
        series = _series(self._rows("trading", "suspended"), trade_status_from="1990-01-02")
        assert self._statuses(series) == ["trading", "suspended"]
        assert series.header.trade_status_from == "1990-01-02"

    def test_a_date_that_is_no_session_starts_at_the_next_bar(self):
        # 2013-11-09 is a Saturday: the Friday bar is before it, Monday's after.
        rows = [_row(ts=_day("2013-11-08"), trade_status="trading"), _row(ts=_day("2013-11-11"), trade_status="trading")]
        series = _series(rows, trade_status_from="2013-11-09")
        assert self._statuses(series) == [None, "trading"]

    @pytest.mark.parametrize("symbol", ["BTC-USD", "EURUSD=X"])
    def test_a_utc_series_starts_at_midnight_utc(self, symbol):
        ref = to_canonical(symbol)
        rows = [_row(ts=_day("2013-11-06T00:00", "UTC"), trade_status="trading"),
                _row(ts=_day("2013-11-07T00:00", "UTC"), trade_status="trading")]
        series = _series(rows, ref=ref, trade_status_from="2013-11-07")
        assert self._statuses(series) == [None, "trading"]

    def test_the_date_round_trips_through_the_wire(self):
        series = _series(self._rows(None, None, "trading", "halted"), trade_status_from="2013-11-07")
        wire = series.to_wire()
        again = Series.model_validate(wire)
        assert again.header.trade_status_from == "2013-11-07" and again.to_wire() == wire
        assert Series.model_validate_json(json.dumps(wire)) == again


# build_series' bytes for a series without trade_status_from, as they were
# before the field existed.
BUILT_WITHOUT_THE_DATE = (
    '{"header":{"instrument_key":"XYZ.XNYS","schema":"ohlcv-1d","price_treatment":"raw","publisher":"t",'
    '"tier":"eod","feed_scope":"composite","price_currency":"USD","display_decimals":2,"display_unit":null,'
    '"ts_unit":"ms","latest_trading_date":null,"revision":0,"asof":1,"coverage":{"requested_start":null,'
    '"requested_end":null,"returned_start":null,"returned_end":null,"truncated":false,"is_complete":false,'
    '"gaps":[]},"fetched_at":1,"watermark":1750086400000,"schema_version":1},"records":['
    '{"ts_event":1750000000000,"open":1.0,"high":2.0,"low":0.5,"close":1.5,"volume":10.0,"vwap":null,'
    '"trades":null,"is_final":false,"adj_factor":2.0,"trade_status":"trading","time":1750000000000},'
    '{"ts_event":1750086400000,"open":1.0,"high":2.0,"low":0.5,"close":1.5,"volume":10.0,"vwap":null,'
    '"trades":null,"is_final":false,"adj_factor":2.0,"trade_status":"trading","time":1750086400000}]}'
)


def test_build_series_without_the_date_writes_the_bytes_it_did_before():
    rows = [_row(ts=T0 + i * 86_400_000, open=1.0, high=2.0, low=0.5, close=1.5, volume=10.0,
                 trade_status="trading", adj_factor=2.0) for i in range(2)]
    series = build_series(rows, ref=to_canonical("XYZ"), schema="ohlcv-1d", publisher="t",
                          price_treatment=PriceTreatment.RAW, tier=Tier.EOD)
    series.header.asof = series.header.fetched_at = 1
    assert json.dumps(series.to_wire(), separators=(",", ":")) == BUILT_WITHOUT_THE_DATE


# The worked example: the last session before a 4-for-1 split closes at 499.23
# raw, with split_factor 56 that day and 224 from the split on, and
# adj_factor 70.937 that day.
PRE_SPLIT = 499.23


def _split_series(treatment, basis_factor):
    series = _series(
        [_row(close=PRE_SPLIT, adj_factor=70.937, split_factor=56),
         _row(ts=T0 + 1, close=125.0, split_factor=224)],
        basis_factor=basis_factor,
    )
    return series.model_copy(
        update={"header": series.header.model_copy(update={"price_treatment": treatment})}
    )


class TestPriceHelpers:
    def test_split_adjusted_to_the_latest_basis(self):
        series = _split_series(PriceTreatment.SPLIT_ADJUSTED, basis_factor=224)
        adjusted = adjusted_price(PRE_SPLIT, series.records[0], series.header)
        assert round(adjusted, 2) == 124.81
        assert raw_price(adjusted, series.records[0], series.header) == pytest.approx(PRE_SPLIT)

    def test_dividend_adjusted_round_trip(self):
        # A basis adj_factor of 4 * 70.937 is one with no distribution after the split.
        series = _split_series(PriceTreatment.DIVIDEND_ADJUSTED, basis_factor=4 * 70.937)
        bar = series.records[0]
        adjusted = adjusted_price(PRE_SPLIT, bar, series.header)
        assert adjusted == pytest.approx(124.8075)
        assert raw_price(adjusted, bar, series.header) == pytest.approx(PRE_SPLIT)

    def test_the_factor_follows_the_header_treatment(self):
        # The same bar and basis give different prices per treatment, so a
        # caller cannot pair one treatment's factor with the other's basis.
        split = _split_series(PriceTreatment.SPLIT_ADJUSTED, basis_factor=224)
        dividend = _split_series(PriceTreatment.DIVIDEND_ADJUSTED, basis_factor=224)
        assert adjusted_price(PRE_SPLIT, split.records[0], split.header) == pytest.approx(PRE_SPLIT * 56 / 224)
        assert adjusted_price(PRE_SPLIT, dividend.records[0], dividend.header) == pytest.approx(
            PRE_SPLIT * 70.937 / 224
        )

    def test_a_raw_series_is_already_raw(self):
        series = _split_series(PriceTreatment.RAW, basis_factor=None)
        bar = series.records[0]
        assert adjusted_price(PRE_SPLIT, bar, series.header) == PRE_SPLIT
        assert raw_price(PRE_SPLIT, bar, series.header) == PRE_SPLIT

    def test_missing_factors_give_none(self):
        no_basis = _split_series(PriceTreatment.SPLIT_ADJUSTED, basis_factor=None)
        assert adjusted_price(PRE_SPLIT, no_basis.records[0], no_basis.header) is None
        assert raw_price(124.81, no_basis.records[0], no_basis.header) is None
        # The second bar has no adj_factor, which a dividend-adjusted series needs.
        dividend = _split_series(PriceTreatment.DIVIDEND_ADJUSTED, basis_factor=283.748)
        assert adjusted_price(125.0, dividend.records[1], dividend.header) is None
        assert raw_price(125.0, dividend.records[1], dividend.header) is None
