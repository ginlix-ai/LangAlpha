"""Dated records: corporate actions and index membership, their validation and wire shape."""

import copy
import json
import math
import pickle
from collections.abc import Mapping

import pytest
from pydantic import ValidationError

import market_protocol
from market_protocol import (
    ActionCoverage,
    ActionGap,
    CorporateAction,
    CorporateActionKind,
    CorporateActions,
    CorporateActionsHeader,
    DateRange,
    DividendType,
    IndexMembership,
    MembershipHeader,
    MembershipSpan,
    UnkeyedMember,
    UnkeyedReason,
)
from market_protocol.models import SCHEMA_VERSION

NON_FINITE = [math.nan, math.inf, -math.inf]
BAD_DATES = ["20240610", "2024-6-10", "2024-W24-1", "2024-02-30", "2024-06-10T00:00", ""]


def _action(**overrides):
    base = {"instrument_key": "AAPL.XNAS", "ex_date": "2024-08-12", "kind": "cash_div", "value": 0.25}
    base.update(overrides)
    return CorporateAction.model_validate(base)


def _actions_wire(records=(), **header):
    base = {
        "instrument_key": "AAPL.XNAS",
        "publisher": "test",
        "asof": 1_796_860_800_000,  # 2026-12-10T00:00Z, the day after through
        "coverage": {
            "split": {"since": "1980-12-12", "through": "2026-12-09"},
            "cash_div": {"since": "2014-01-02", "through": "2026-12-09"},
        },
    }
    base.update(header)
    return {"header": base, "records": list(records)}


def _actions(records=(), **header):
    return CorporateActions.model_validate(_actions_wire(records, **header))


SPLIT = {"instrument_key": "AAPL.XNAS", "ex_date": "2020-08-31", "kind": "split", "value": 4.0}
DIVIDEND = {
    "instrument_key": "AAPL.XNAS", "ex_date": "2024-08-12", "kind": "cash_div", "value": 0.25,
    "div_type": "regular", "payment_date": "2024-08-15", "event_id": "ev-1",
}


class TestCorporateAction:
    def test_required_fields(self):
        required = {n for n, f in CorporateAction.model_fields.items() if f.is_required()}
        assert required == {"instrument_key", "ex_date", "kind", "value"}

    @pytest.mark.parametrize(("kind", "value"), [
        ("cash_div", 0.25), ("split", 4.0), ("split", 0.125), ("split", 1.1), ("split", 1.0), ("rights", 0.93), ("rights", 1.0),
    ])
    def test_values_by_kind(self, kind, value):
        action = _action(kind=kind, value=value)
        assert (action.kind, action.value) == (CorporateActionKind(kind), value)

    @pytest.mark.parametrize("kind", ["cash_div", "split", "rights"])
    @pytest.mark.parametrize("bad", [0, -0.5, *NON_FINITE])
    def test_value_is_finite_and_positive(self, kind, bad):
        with pytest.raises(ValidationError):
            _action(kind=kind, value=bad)

    @pytest.mark.parametrize("bad", [1.0001, 2.0])
    def test_a_rights_factor_is_at_most_one(self, bad):
        with pytest.raises(ValidationError, match=r"\(0, 1\]"):
            _action(kind="rights", value=bad)

    @pytest.mark.parametrize(("field", "value"), [("div_type", "special"), ("currency", "USD")])
    @pytest.mark.parametrize("kind", ["split", "rights"])
    def test_dividend_fields_belong_to_a_cash_dividend(self, field, value, kind):
        with pytest.raises(ValidationError, match="belongs to a cash_div"):
            _action(kind=kind, value=0.5, **{field: value})
        assert getattr(_action(**{field: value}), field) == value

    @pytest.mark.parametrize("div_type", ["regular", "special"])
    def test_div_type(self, div_type):
        assert _action(div_type=div_type).div_type is DividendType(div_type)

    @pytest.mark.parametrize("bad", ["interim", "Special", ""])
    def test_an_unknown_div_type_is_refused(self, bad):
        with pytest.raises(ValidationError):
            _action(div_type=bad)

    def test_currency_defaults_to_the_price_currency(self):
        assert _action().currency is None
        assert _action(currency="CNY").currency == "CNY"

    @pytest.mark.parametrize("bad", ["usd", "US", "USDT", "GBX", ""])
    def test_currency_is_a_major_iso_code(self, bad):
        with pytest.raises(ValidationError):
            _action(currency=bad)

    @pytest.mark.parametrize("field", ["ex_date", "payment_date"])
    @pytest.mark.parametrize("bad", BAD_DATES)
    def test_dates_are_iso_calendar_dates(self, field, bad):
        with pytest.raises(ValidationError, match="YYYY-MM-DD"):
            _action(**{field: bad})

    def test_an_empty_event_id_is_refused(self):
        with pytest.raises(ValidationError):
            _action(event_id="")

    def test_payment_date_may_precede_the_ex_date(self):
        assert _action(ex_date="2024-08-12", payment_date="2024-08-09").payment_date == "2024-08-09"

    def test_an_unknown_kind_is_refused_on_its_own(self):
        with pytest.raises(ValidationError):
            _action(kind="spinoff")

    def test_null_optionals_are_left_off_the_wire(self):
        wire = _action().model_dump(by_alias=True, mode="json")
        assert wire == {"instrument_key": "AAPL.XNAS", "ex_date": "2024-08-12", "kind": "cash_div", "value": 0.25}
        explicit = {**wire, **dict.fromkeys(
            ("div_type", "currency", "payment_date", "event_id", "source", "date_note"))}
        assert CorporateAction.model_validate(explicit).model_dump(mode="json") == wire

    def test_every_field_is_written_when_set(self):
        action = _action(
            div_type="special", currency="HKD", payment_date="2024-09-01", event_id="ev-9",
            source="exchange notice", date_note="dated by the price move",
        )
        wire = action.model_dump(by_alias=True, mode="json")
        assert set(wire) == {
            "instrument_key", "ex_date", "kind", "value", "div_type", "currency",
            "payment_date", "event_id", "source", "date_note",
        }
        assert CorporateAction.model_validate(wire) == action


class TestActionCoverage:
    def test_one_day(self):
        assert ActionCoverage(since="2024-01-02", through="2024-01-02").since == "2024-01-02"

    def test_since_is_not_after_through(self):
        with pytest.raises(ValidationError, match="after through"):
            ActionCoverage(since="2024-01-03", through="2024-01-02")

    @pytest.mark.parametrize("field", ["since", "through"])
    @pytest.mark.parametrize("bad", BAD_DATES)
    def test_dates_are_iso_calendar_dates(self, field, bad):
        payload = {"since": "2014-01-02", "through": "2026-12-09", field: bad}
        with pytest.raises(ValidationError, match="YYYY-MM-DD"):
            ActionCoverage.model_validate(payload)


class TestActionGaps:
    STRETCH = {"since": "2014-01-02", "through": "2026-12-09"}

    def _coverage(self, *gaps):
        return ActionCoverage.model_validate({**self.STRETCH, "gaps": [{"since": a, "through": b} for a, b in gaps]})

    def test_gaps_lie_inside_the_stretch_in_order(self):
        coverage = self._coverage(("2014-01-02", "2014-01-02"), ("2020-03-05", "2020-03-09"), ("2026-12-09", "2026-12-09"))
        assert [(g.since, g.through) for g in coverage.gaps] == [
            ("2014-01-02", "2014-01-02"), ("2020-03-05", "2020-03-09"), ("2026-12-09", "2026-12-09")]
        wire = coverage.model_dump(mode="json")
        assert wire["gaps"] == [{"since": "2014-01-02", "through": "2014-01-02"},
                                {"since": "2020-03-05", "through": "2020-03-09"},
                                {"since": "2026-12-09", "through": "2026-12-09"}]
        assert ActionCoverage.model_validate(wire) == coverage

    def test_a_gap_s_first_day_is_not_after_its_last(self):
        with pytest.raises(ValidationError, match="after through"):
            ActionGap(since="2020-03-09", through="2020-03-05")

    @pytest.mark.parametrize("gap", [("2014-01-01", "2014-01-03"), ("2026-12-08", "2026-12-10")])
    def test_a_gap_lies_within_the_stretch(self, gap):
        with pytest.raises(ValidationError, match="not within"):
            self._coverage(gap)

    @pytest.mark.parametrize("gaps", [
        [("2020-03-09", "2020-03-10"), ("2020-03-05", "2020-03-06")],  # out of order
        [("2020-03-05", "2020-03-09"), ("2020-03-08", "2020-03-12")],  # overlapping
        [("2020-03-05", "2020-03-09"), ("2020-03-10", "2020-03-12")],  # touching: one gap
    ])
    def test_gaps_are_sorted_and_merged(self, gaps):
        with pytest.raises(ValidationError, match="sorted and merged"):
            self._coverage(*gaps)
        # A day between them is two gaps.
        assert len(self._coverage(("2020-03-05", "2020-03-09"), ("2020-03-11", "2020-03-12")).gaps) == 2

    @pytest.mark.parametrize("bad", BAD_DATES)
    def test_a_gap_s_dates_are_iso_calendar_dates(self, bad):
        with pytest.raises(ValidationError, match="YYYY-MM-DD"):
            ActionGap.model_validate({"since": bad, "through": "2020-03-09"})

    @pytest.mark.parametrize("empty", [None, [], (), iter(())], ids=["none", "list", "tuple", "iterator"])
    def test_no_gaps_leave_the_wire_as_it_was(self, empty):
        coverage = ActionCoverage(**self.STRETCH, gaps=empty)
        assert coverage.gaps is None and coverage == ActionCoverage(**self.STRETCH)
        answer = _actions(coverage={"split": {**self.STRETCH, "gaps": empty}})
        assert answer.model_dump_json() == _actions(coverage={"split": self.STRETCH}).model_dump_json()
        assert answer.to_wire()["header"]["coverage"]["split"] == self.STRETCH

    def test_a_record_inside_a_gap_is_valid(self):
        answer = _actions([DIVIDEND], coverage={"cash_div": {**self.STRETCH, "gaps": [
            {"since": "2024-08-12", "through": "2024-08-13"}]}})
        assert answer.records[0].ex_date == "2024-08-12"
        assert CorporateActions.model_validate(answer.to_wire()) == answer

    def test_gaps_are_frozen(self):
        coverage = self._coverage(("2020-03-05", "2020-03-09"))
        with pytest.raises(ValidationError, match="frozen"):
            coverage.gaps[0].since = "2020-03-01"  # type: ignore[misc]
        with pytest.raises(ValidationError, match="frozen"):
            coverage.gaps = None  # type: ignore[misc]


class TestCorporateActions:
    def test_round_trip_through_the_wire(self):
        answer = _actions([SPLIT, DIVIDEND])
        wire = answer.to_wire()
        assert wire["header"]["coverage"]["split"] == {"since": "1980-12-12", "through": "2026-12-09"}
        assert wire["header"]["schema_version"] == SCHEMA_VERSION
        assert wire["records"] == [SPLIT, DIVIDEND]
        again = CorporateActions.model_validate(wire)
        assert again == answer and again.to_wire() == wire
        assert CorporateActions.model_validate_json(answer.model_dump_json()) == answer
        assert json.loads(json.dumps(wire)) == wire

    def test_wire_field_names(self):
        wire = _actions([SPLIT]).to_wire()
        assert set(wire) == {"header", "records"}
        assert set(wire["header"]) == {"instrument_key", "publisher", "asof", "coverage", "schema_version"}

    def test_empty_records_under_coverage_mean_no_event(self):
        answer = _actions()
        assert answer.records == ()
        assert set(answer.header.coverage) == {CorporateActionKind.SPLIT, CorporateActionKind.CASH_DIV}
        assert CorporateActionKind.RIGHTS not in answer.header.coverage  # not supplied, not none

    def test_coverage_may_be_empty(self):
        assert _actions(coverage={}).header.coverage == {}

    def test_a_record_of_an_uncovered_kind_is_refused(self):
        rights = {**SPLIT, "kind": "rights", "value": 0.9}
        with pytest.raises(ValidationError, match="not covered"):
            _actions([rights])

    def test_a_record_before_its_kind_coverage_is_kept(self):
        # An older event the publisher holds: true, though nothing before since is promised complete.
        early = {**DIVIDEND, "ex_date": "2013-11-06"}
        assert _actions([early]).records[0].ex_date == "2013-11-06"

    def test_two_events_on_one_ex_date_are_two_records_and_an_event_id_names_one(self):
        # A bonus issue and a split on one day: both split records, both apply.
        bonus = {**SPLIT, "value": 1.1, "event_id": "b-1"}
        split = {**SPLIT, "value": 5.0, "event_id": "s-1"}
        assert [r.value for r in _actions([bonus, split]).records] == [1.1, 5.0]
        # Without ids they are still two events, never one sent twice.
        assert len(_actions([{**SPLIT, "value": 1.1}, {**SPLIT, "value": 1.1}]).records) == 2
        with pytest.raises(ValidationError, match=r"event_id repeated within one answer: b-1, s-1 "):
            _actions([split, bonus, {**split, "event_id": "b-1"}, {**bonus, "event_id": "s-1"}, bonus])

    def test_an_announced_record_after_through_is_kept(self):
        ahead = {**DIVIDEND, "ex_date": "2027-02-08"}
        assert _actions([ahead]).records[0].ex_date == "2027-02-08"

    @pytest.mark.parametrize(("asof", "through", "ok"), [
        (1_796_860_800_000, "2026-12-10", True),  # 2026-12-10T00:00Z: that UTC day itself
        (1_796_860_800_000 - 1, "2026-12-10", False),  # a millisecond before it
        (1_796_868_000_000, "2026-12-10", True),  # 02:00Z, still the 9th in New York: the UTC date decides
        (1_796_860_800_000, "2026-12-11", False),
    ])
    def test_coverage_ends_no_later_than_the_utc_date_of_asof(self, asof, through, ok):
        coverage = {"split": {"since": "1980-12-12", "through": through}}
        if ok:
            assert _actions(asof=asof, coverage=coverage).header.coverage[CorporateActionKind.SPLIT].through == through
        else:
            with pytest.raises(ValidationError, match="after the UTC date of asof"):
                _actions(asof=asof, coverage=coverage)

    def test_a_record_for_another_instrument_is_refused(self):
        with pytest.raises(ValidationError, match="in an answer for"):
            _actions([{**SPLIT, "instrument_key": "0700.XHKG"}])

    def test_an_unknown_kind_is_skipped_in_records_and_coverage(self):
        wire = _actions_wire([SPLIT, {**SPLIT, "kind": "spinoff", "value": 0.8}, DIVIDEND])
        wire["header"]["coverage"]["spinoff"] = {"since": "2000-01-03", "through": "2026-12-09"}
        answer = CorporateActions.model_validate(wire)
        assert [r.kind for r in answer.records] == [CorporateActionKind.SPLIT, CorporateActionKind.CASH_DIV]
        assert "spinoff" not in answer.header.coverage
        assert answer.to_wire() == _actions([SPLIT, DIVIDEND]).to_wire()
        assert CorporateActions.model_validate_json(json.dumps(wire)) == answer
        # Any iterable of records, not only a list.
        assert CorporateActions.model_validate({**wire, "records": tuple(wire["records"])}) == answer
        assert CorporateActions.model_validate({**wire, "records": (r for r in wire["records"])}) == answer

    def test_records_that_fail_while_being_read_fail_the_answer(self):
        def broken():
            yield SPLIT
            raise TypeError("the source broke")

        with pytest.raises(TypeError, match="the source broke"):
            CorporateActions.model_validate({**_actions_wire(), "records": broken()})

    def test_a_skipped_record_is_still_checked_for_its_instrument(self):
        stray = {**SPLIT, "kind": "spinoff", "instrument_key": "0700.XHKG"}
        with pytest.raises(ValidationError, match="in an answer for"):
            _actions([SPLIT, stray])

    @pytest.mark.parametrize("near_miss", ["CASH_DIV", " cash_div", "Split", "cash-div"])
    def test_a_misspelt_known_kind_is_refused_not_skipped(self, near_miss):
        # Skipping it would drop an event while the coverage still claims its kind complete.
        with pytest.raises(ValidationError, match="misspelling"):
            _actions([{**DIVIDEND, "kind": near_miss}])
        wire = _actions_wire()
        wire["header"]["coverage"][near_miss] = {"since": "2000-01-03", "through": "2026-12-09"}
        with pytest.raises(ValidationError, match="misspelling"):
            CorporateActions.model_validate(wire)

    def test_building_in_code_refuses_an_unknown_kind(self):
        # Only reading skips one: a producer's own record is never dropped.
        header = _actions().header
        with pytest.raises(ValidationError):
            CorporateActions(header=header, records=[{**SPLIT, "kind": "spinoff"}])
        with pytest.raises(ValidationError):
            CorporateActionsHeader(**{**_actions_wire()["header"], "coverage": {"spinoff": {
                "since": "2000-01-03", "through": "2026-12-09"}}})

    @pytest.mark.parametrize("broken", [{"kind": None}, {"kind": 3}])
    def test_a_missing_or_malformed_kind_still_fails(self, broken):
        with pytest.raises(ValidationError):
            _actions([{**SPLIT, **broken}])
        missing = {k: v for k, v in SPLIT.items() if k != "kind"}
        with pytest.raises(ValidationError):
            _actions([missing])

    def test_unknown_keys_ignored_at_every_level(self):
        wire = _actions([SPLIT, DIVIDEND]).to_wire()
        newer = copy.deepcopy(wire)
        newer["added_later"] = 1
        newer["header"]["added_later"] = 1
        newer["header"]["coverage"]["split"]["added_later"] = 1
        newer["records"][0]["added_later"] = 1
        assert CorporateActions.model_validate(newer).to_wire() == wire

    def test_an_answer_is_an_immutable_value(self):
        # An edit could otherwise leave a state construction refuses, which to_wire would write.
        answer = _actions([SPLIT, {**DIVIDEND, "currency": "EUR"}])
        wire = answer.to_wire()
        edits = [
            (answer.records[1], "kind", "split"),  # a split with a currency
            (answer.records[0], "value", 2.0),
            (answer.header.coverage[CorporateActionKind.SPLIT], "since", "2027-01-04"),  # after through
            (answer.header, "instrument_key", "0700.XHKG"),
            (answer.header, "coverage", {}),
            (answer, "records", ()),
        ]
        for target, name, value in edits:
            with pytest.raises(ValidationError, match="frozen"):
                setattr(target, name, value)
        with pytest.raises(AttributeError):
            answer.records.append(_action(instrument_key="0700.XHKG"))
        assert answer.to_wire() == wire

    def test_the_coverage_mapping_cannot_be_edited(self):
        # Emptied, it would leave records of kinds no longer covered: a wire this library refuses to read.
        answer = _actions([SPLIT, DIVIDEND])
        wire = answer.to_wire()
        coverage = answer.header.coverage
        with pytest.raises(AttributeError):
            coverage.clear()
        with pytest.raises(AttributeError):
            coverage.pop(CorporateActionKind.SPLIT)
        with pytest.raises(TypeError):
            coverage[CorporateActionKind.RIGHTS] = coverage[CorporateActionKind.SPLIT]
        with pytest.raises(TypeError):
            del coverage[CorporateActionKind.SPLIT]
        assert answer.to_wire() == wire
        assert CorporateActions.model_validate(wire) == answer

    def test_the_coverage_reads_and_writes_as_a_plain_mapping(self):
        answer = _actions([SPLIT, DIVIDEND])
        coverage = answer.header.coverage
        assert isinstance(coverage, Mapping) and set(coverage) == {CorporateActionKind.SPLIT, CorporateActionKind.CASH_DIV}
        assert coverage == {k: v for k, v in coverage.items()}  # equal to the dict it was read from
        assert type(answer.header.model_dump()["coverage"]) is dict
        # The JSON is the wire's, in its order, as a dict field wrote it.
        assert answer.model_dump_json() == json.dumps(answer.to_wire(), separators=(",", ":"))
        assert answer.to_wire()["header"]["coverage"] == _actions_wire()["header"]["coverage"]
        # Built from another answer's coverage, as a producer copying a header does.
        again = CorporateActionsHeader(**{**answer.header.model_dump(), "coverage": coverage})
        assert again == answer.header and hash(again) == hash(answer.header)
        assert copy.deepcopy(answer) == answer and pickle.loads(pickle.dumps(answer)) == answer

    def test_header_requires_its_lineage(self):
        required = {n for n, f in CorporateActionsHeader.model_fields.items() if f.is_required()}
        assert required == {"instrument_key", "publisher", "asof", "coverage"}


def _membership_wire(records=(), **header):
    base = {
        "index": "HSI.INDEX",
        "publisher": "test",
        "asof": 1_750_000_000_000,
        "start": "2020-01-02",
        "end": "2020-12-31",
        "first_snapshot": "2015-01-02",
        "last_snapshot": "2026-12-09",
        "carried": [{"start": "2018-03-05", "end": "2018-03-09"}],
    }
    base.update(header)
    return {"header": base, "records": list(records)}


def _membership(records=(), **header):
    return IndexMembership.model_validate(_membership_wire(records, **header))


def _span(member="0700.XHKG", in_date="2015-01-02", out_date=None, index="HSI.INDEX"):
    return {"index": index, "member": member, "in_date": in_date, "out_date": out_date}


class TestMembershipSpan:
    def test_out_date_is_required_but_nullable(self):
        assert MembershipSpan.model_validate(_span()).out_date is None
        with pytest.raises(ValidationError):
            MembershipSpan.model_validate({"index": "HSI.INDEX", "member": "0700.XHKG", "in_date": "2015-01-02"})

    def test_a_null_out_date_is_written(self):
        assert MembershipSpan.model_validate(_span()).model_dump(mode="json")["out_date"] is None

    @pytest.mark.parametrize("out_date", ["2015-01-02", "2014-12-31"])
    def test_out_date_is_after_in_date(self, out_date):
        with pytest.raises(ValidationError, match="not after in_date"):
            MembershipSpan.model_validate(_span(out_date=out_date))

    @pytest.mark.parametrize("field", ["in_date", "out_date"])
    @pytest.mark.parametrize("bad", BAD_DATES)
    def test_dates_are_iso_calendar_dates(self, field, bad):
        with pytest.raises(ValidationError, match="YYYY-MM-DD"):
            MembershipSpan.model_validate({**_span(out_date="2020-06-01"), field: bad})


class TestMembershipHeader:
    @pytest.mark.parametrize("field", ["start", "end", "first_snapshot", "last_snapshot"])
    @pytest.mark.parametrize("bad", BAD_DATES)
    def test_dates_are_iso_calendar_dates(self, field, bad):
        with pytest.raises(ValidationError, match="YYYY-MM-DD"):
            MembershipHeader.model_validate({**_membership_wire()["header"], field: bad})

    @pytest.mark.parametrize(("first", "last"), [("start", "end"), ("first_snapshot", "last_snapshot")])
    def test_ranges_are_ordered(self, first, last):
        header = _membership_wire()["header"]
        with pytest.raises(ValidationError, match="is after"):
            MembershipHeader.model_validate({**header, first: header[last], last: header[first]})

    def test_a_range_is_ordered(self):
        with pytest.raises(ValidationError, match="is after end"):
            DateRange(start="2018-03-09", end="2018-03-05")

    @pytest.mark.parametrize("stretch", [
        {"start": "2015-01-02", "end": "2015-01-09"},  # starts on the first snapshot
        {"start": "2026-12-01", "end": "2026-12-09"},  # ends on the last snapshot
        {"start": "2010-01-04", "end": "2010-01-08"},  # before any snapshot
    ])
    def test_carried_lies_strictly_between_the_snapshots(self, stretch):
        with pytest.raises(ValidationError, match="strictly between"):
            _membership(carried=[stretch])

    def test_carried_covers_the_whole_history_not_the_range(self):
        # The range is 2020; stretches before and after it are still named.
        stretches = [{"start": "2018-03-05", "end": "2018-03-09"}, {"start": "2023-07-03", "end": "2023-07-04"}]
        assert _membership(carried=stretches).to_wire()["header"]["carried"] == stretches

    def test_carried_is_required_and_may_be_empty(self):
        assert _membership(carried=[]).header.carried == ()
        header = _membership_wire()["header"]
        del header["carried"]
        with pytest.raises(ValidationError):
            MembershipHeader.model_validate(header)


def _unkeyed(code="00388", in_date="2019-03-04", out_date=None, reason="no_listing"):
    return {"code": code, "in_date": in_date, "out_date": out_date, "reason": reason}


class TestUnkeyedMember:
    def test_the_list_is_always_written_and_an_older_answer_without_it_reads_as_none(self):
        wire = _membership([_span()]).to_wire()
        assert wire["unkeyed"] == []
        assert IndexMembership.model_validate(wire).unkeyed == ()
        del wire["unkeyed"]
        assert IndexMembership.model_validate(wire).unkeyed == ()

    def test_round_trip_through_the_wire(self):
        entries = [_unkeyed(), _unkeyed("ZZZ", "2015-01-02", "2020-03-02", "ambiguous")]
        answer = IndexMembership.model_validate({**_membership_wire([_span()]), "unkeyed": entries})
        wire = answer.to_wire()
        assert wire["unkeyed"] == entries
        assert IndexMembership.model_validate_json(answer.model_dump_json()) == answer
        assert answer.unkeyed[1].reason is UnkeyedReason.AMBIGUOUS

    def test_a_reason_this_pin_lacks_reads_as_null_and_keeps_the_entry(self):
        wire = {**_membership_wire(), "unkeyed": [_unkeyed(reason="delisted_feed")]}
        assert IndexMembership.model_validate(wire).unkeyed[0].reason is None
        with pytest.raises(ValidationError):
            UnkeyedMember(code="00388", in_date="2019-03-04", out_date=None, reason="delisted_feed")
        with pytest.raises(ValidationError, match="names its reason"):
            UnkeyedMember(code="00388", in_date="2019-03-04", out_date=None, reason=None)

    def test_out_date_is_required_nullable_and_after_in_date(self):
        with pytest.raises(ValidationError):
            UnkeyedMember.model_validate({"code": "00388", "in_date": "2019-03-04", "reason": "ambiguous"})
        with pytest.raises(ValidationError, match="not after in_date"):
            UnkeyedMember.model_validate(_unkeyed(out_date="2019-03-04"))
        with pytest.raises(ValidationError):
            UnkeyedMember.model_validate(_unkeyed(code=""))

    @pytest.mark.parametrize(("entries", "match"), [
        ([_unkeyed("B"), _unkeyed("A")], "sorted by code"),
        ([_unkeyed(in_date="2019-03-04"), _unkeyed(in_date="2016-01-04", out_date="2017-01-03")], "sorted by code"),
        ([_unkeyed(in_date="2016-01-04", out_date="2020-03-05"), _unkeyed(in_date="2020-03-04")], "overlaps"),
        ([_unkeyed(in_date="2016-01-04"), _unkeyed(in_date="2019-03-04")], "overlaps"),
        ([_unkeyed(in_date="2014-12-31")], "outside the snapshots"),
        ([_unkeyed(in_date="2015-01-02", out_date="2026-12-10")], "after the last snapshot"),
        ([_unkeyed(in_date="2021-01-04")], "does not overlap"),
        ([_unkeyed(in_date="2015-01-02", out_date="2020-01-02")], "does not overlap"),
    ])
    def test_entries_are_held_to_the_rules_of_spans(self, entries, match):
        with pytest.raises(ValidationError, match=match):
            IndexMembership.model_validate({**_membership_wire(), "unkeyed": entries})

    def test_entries_are_frozen(self):
        entry = UnkeyedMember.model_validate(_unkeyed())
        with pytest.raises(ValidationError):
            entry.code = "00700"  # type: ignore[misc]


class TestIndexMembership:
    def test_round_trip_through_the_wire(self):
        answer = _membership([_span(), _span("0005.XHKG", "2015-01-02", "2020-06-08")])
        wire = answer.to_wire()
        assert set(wire["header"]) == {
            "index", "publisher", "asof", "start", "end", "first_snapshot",
            "last_snapshot", "carried", "schema_version",
        }
        assert set(wire["records"][0]) == {"index", "member", "in_date", "out_date"}
        again = IndexMembership.model_validate(wire)
        assert again == answer and again.to_wire() == wire
        assert IndexMembership.model_validate_json(answer.model_dump_json()) == answer

    def test_a_member_that_left_inside_the_range_is_listed(self):
        # Survivorship: membership over a range, not as of its last date.
        answer = _membership([_span(), _span("0005.XHKG", "2015-01-02", "2020-06-08")])
        assert {s.member for s in answer.records} == {"0700.XHKG", "0005.XHKG"}

    @pytest.mark.parametrize("span", [
        _span(in_date="2021-03-08"),  # joined after the range
        _span(in_date="2015-01-02", out_date="2020-01-02"),  # left on its first date, exclusive end
    ])
    def test_a_span_outside_the_range_is_refused(self, span):
        with pytest.raises(ValidationError, match="does not overlap"):
            _membership([span])

    def test_a_span_is_whole_not_cut_to_the_range(self):
        span = _span(in_date="2016-09-05", out_date="2020-01-03")
        assert _membership([span]).records[0].in_date == "2016-09-05"

    def test_no_span_starts_before_the_first_snapshot(self):
        with pytest.raises(ValidationError, match="outside the snapshots"):
            _membership([_span(in_date="2014-12-31")])

    def test_an_in_date_on_the_first_snapshot_is_the_snapshot_bound(self):
        # The only in_date earlier than any the snapshots could see, so it reads "at least since".
        answer = _membership([_span(in_date="2015-01-02"), _span("9988.XHKG", in_date="2019-12-23")])
        bound = answer.header.first_snapshot
        assert [s.in_date == bound for s in answer.records] == [True, False]

    def test_no_out_date_after_the_last_snapshot(self):
        with pytest.raises(ValidationError, match="after the last snapshot"):
            _membership([_span(out_date="2026-12-10")])
        assert _membership([_span(out_date="2026-12-09")]).records[0].out_date == "2026-12-09"

    def test_a_range_past_the_last_snapshot_holds_the_members_at_it(self):
        # The newest snapshot is a day or more old on most asks: the answer is who was in at it, claimed no later.
        for start, end in (("2026-12-01", "2027-01-04"), ("2027-01-04", "2027-01-04")):
            answer = _membership([_span()], start=start, end=end)
            assert answer.records[0].out_date is None and answer.header.last_snapshot == "2026-12-09"
        left = _span("9988.XHKG", in_date="2019-12-23", out_date="2026-12-04")
        assert len(_membership([_span(), left], start="2026-12-01", end="2027-01-04").records) == 2
        with pytest.raises(ValidationError, match="does not overlap"):
            _membership([left], start="2027-01-04", end="2027-01-04")

    def test_one_members_spans_never_overlap(self):
        left_and_rejoined = [_span(out_date="2020-03-02"), _span(in_date="2020-06-08")]
        assert len(_membership(left_and_rejoined).records) == 2
        assert len(_membership([_span(out_date="2020-06-08"), _span(in_date="2020-06-08")]).records) == 2
        for spans in (
            [_span(out_date="2020-06-09"), _span(in_date="2020-06-08")],
            [_span(), _span(in_date="2020-06-08")],
            [_span(in_date="2020-06-08"), _span()],
        ):
            with pytest.raises(ValidationError, match="overlaps"):
                _membership(spans)

    def test_an_answer_is_an_immutable_value(self):
        answer = _membership([_span(), _span("0005.XHKG", "2015-01-02", "2020-06-08")])
        wire = answer.to_wire()
        for target, name, value in [
            (answer.records[1], "out_date", "2014-01-02"),  # before in_date
            (answer.header, "first_snapshot", "2027-01-04"),  # after last_snapshot
            (answer.header.carried[0], "start", "2019-01-02"),  # after end
            (answer, "records", ()),
        ]:
            with pytest.raises(ValidationError, match="frozen"):
                setattr(target, name, value)
        with pytest.raises(AttributeError):
            answer.records.append(_span(index="HSCE.INDEX"))
        assert answer.to_wire() == wire

    def test_a_span_of_another_index_is_refused(self):
        with pytest.raises(ValidationError, match="in an answer for"):
            _membership([_span(index="HSCE.INDEX")])

    def test_unknown_keys_ignored_at_every_level(self):
        wire = _membership([_span()]).to_wire()
        newer = copy.deepcopy(wire)
        newer["added_later"] = 1
        newer["header"]["added_later"] = 1
        newer["header"]["carried"][0]["added_later"] = 1
        newer["records"][0]["added_later"] = 1
        assert IndexMembership.model_validate(newer).to_wire() == wire


def test_the_index_keys_in_these_examples_resolve():
    assert market_protocol.from_instrument_key("HSI.INDEX").instrument_key == "HSI.INDEX"
    assert market_protocol.from_instrument_key("0700.XHKG").instrument_key == "0700.XHKG"


def test_the_kinds_are_pinned():
    # Open, so a new kind is additive; renaming one still breaks every reader.
    assert [k.value for k in CorporateActionKind] == ["cash_div", "split", "rights"]
