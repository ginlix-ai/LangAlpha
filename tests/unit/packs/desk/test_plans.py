"""A plan reaches the Desk only with levels that agree with its own sides,
and every R it shows is computed, never typed."""

from __future__ import annotations

import asyncio

import pytest

from src.packs.desk.plans import PlanIn
from src.packs.desk.tools import make_track_plan

pytestmark = pytest.mark.pack("desk")

PLAN = dict(
    instrument="xauusd",
    quote_symbol="gc=f",
    venue="GC futures",
    reference_price=3716.2,
    headline="Trade the range",
    bias="Neutral early, bullish from Wednesday",
    valid_until="2099-12-18",
    setups=[
        dict(label="Sell the range top", side="short", entry_low=3745, entry_high=3755, stop=3790, targets=[3670, 3645]),
        dict(label="Buy the hold", side="long", entry_low=3700, stop=3622, targets=[3845, 3878]),
    ],
)


def _with_setup(**setup):
    return {**PLAN, "setups": [{**PLAN["setups"][1], **setup}]}


def test_r_comes_from_the_middle_of_the_entry_zone():
    plan = PlanIn(**PLAN)
    assert plan.instrument == "XAUUSD" and plan.quote_symbol == "GC=F"
    assert [s.r_multiples() for s in plan.setups] == [[2.0, 2.62], [1.86, 2.28]]
    assert plan.setups_for_storage()[1]["r_multiples"] == [1.86, 2.28]
    assert plan.reference_price == 3716.2
    assert PlanIn(**{**PLAN, "reference_price": None}).reference_price is None


@pytest.mark.parametrize(
    ("setup", "refusal"),
    [
        (dict(stop=3710), "a long's stop must sit below its entry"),
        (dict(targets=[3690]), "a long's targets must sit above its entry"),
        (dict(targets=[3878, 3845]), "targets go nearest first"),
        (dict(side="short", stop=3650, targets=[3600]), "a short's stop must sit above its entry"),
    ],
)
def test_levels_that_contradict_their_side_are_refused_in_words_the_agent_can_act_on(setup, refusal):
    tool = make_track_plan("user-1", None, None)
    answer = asyncio.run(tool.ainvoke(_with_setup(**setup)))
    assert answer.startswith("Not recorded, fix and call again")
    assert refusal in answer


def test_a_plan_with_no_user_or_a_past_window_is_not_recorded():
    assert asyncio.run(make_track_plan(None, None, None).ainvoke(PLAN)) == "Not recorded: this conversation has no user."
    past = {**PLAN, "valid_until": "2000-01-01"}
    assert asyncio.run(make_track_plan("user-1", None, None).ainvoke(past)) == "Not recorded: valid_until is in the past."
