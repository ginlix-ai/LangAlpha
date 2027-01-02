"""The state a fired wakeup shows while its notice waits: on the thread's next
turn, on usage, or on the Claude plan's reset, which it names."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from src.server.services.wakeups.listing import wakeup_out
from src.tools.wakeups.describe import check_lines
from tests.unit.server.services.wakeups.rows import UTC, base_row

NOW = datetime(2026, 10, 21, 14, 0, tzinfo=UTC)
RESET = NOW + timedelta(hours=2)
HOLD = {"reset_at": RESET.isoformat(), "window": "five_hour", "known": True}


def _fired(**over) -> dict:
    return base_row(
        kind="at",
        timezone="UTC",
        status="fired",
        schedule=[NOW - timedelta(hours=1)],
        fires_done=1,
        last_fired_seq=1,
        last_fired_at=NOW - timedelta(hours=1),
        **over,
    )


@pytest.mark.parametrize(
    ("over", "state", "reset"),
    [
        ({}, "held", None),
        ({"notice_waiting": True}, "held_usage", None),
        ({"notice_waiting": True, "notice_plan_hold": HOLD}, "held_plan", RESET),
        # Claude named no reset: the hold runs to its own bound, which is no reset time.
        ({"notice_waiting": True, "notice_plan_hold": {**HOLD, "known": False}}, "held_plan", None),
        (
            {
                "notice_waiting": True,
                "notice_plan_reset": RESET,
                "notice_too_late": True,
            },
            "held",
            None,
        ),
        ({"notice_plan_hold": HOLD, "delivered_seq": 1}, "fired", None),
    ],
)
def test_a_held_notice_names_what_it_waits_for(over, state, reset):
    out = wakeup_out(_fired(**over), NOW)
    assert (out.state, out.plan_reset_at) == (state, reset)


def _checked(**over) -> dict:
    return _fired(**{"check_spec": {"script": "a/b.py", "agent": "Material?", "steps": 12, "data": ["news"], "model": "m"}, "check_log": [], **over})


def test_a_fire_reads_as_checking_until_its_look_settles():
    look = {"seq": 1, "at": NOW.isoformat(), "state": "wake", "note": "n", "woke": True}
    assert wakeup_out(_checked(), NOW).state == "checking"
    assert wakeup_out(_checked(check_log=[look]), NOW).state == "held"
    assert wakeup_out(_checked(check_log=[look], delivered_seq=1), NOW).state == "fired"


def test_a_check_lists_what_it_reads_and_its_looks_newest_first():
    looks = [
        {"seq": n, "at": (NOW + timedelta(hours=n)).isoformat(), "state": "quiet", "note": str(n), "woke": False}
        for n in (1, 2)
    ]
    check = wakeup_out(_checked(check_log=looks), NOW).check
    assert (check.kind, check.target, check.script, check.steps, check.data, check.model) == (
        "agent", "Material?", "a/b.py", 12, ["news"], "m"
    )
    assert [look.note for look in check.looks] == ["2", "1"]
    assert wakeup_out(_fired(), NOW).check is None


@pytest.mark.parametrize(
    ("spec", "status", "told"),
    [
        ({"ask": "Has Adobe filed?"}, "armed", True),
        # Nothing is left to cancel.
        ({"ask": "Has Adobe filed?"}, "fired", False),
        # A script and an agent can tell new from old; a question cannot.
        ({"script": "a/b.py"}, "armed", False),
        ({"agent": "Any deal?"}, "armed", False),
    ],
)
def test_a_question_still_set_after_its_yes_says_it_would_wake_again(spec, status, told):
    look = {"seq": 1, "at": NOW.isoformat(), "state": "wake", "note": "filed", "woke": True}
    lines = check_lines({**_checked(check_spec=spec, check_log=[look]), "status": status}, 1, "UTC")
    assert ("a yes stays yes" in lines[0]) is told
