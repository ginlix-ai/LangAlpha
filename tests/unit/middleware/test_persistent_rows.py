"""A client-mode persistent turn is told the time every ten minutes, and its
brief again at once when a compaction took the turn row stating it away."""

from datetime import UTC, datetime, timedelta

from langchain_core.messages import HumanMessage

from harness.agent.middleware.runtime_context.persistent import persistent_time_row
from harness.agent.middleware.runtime_context.turn_context import PersistentTurn

OPENED = datetime(2026, 12, 17, 18, 0, tzinfo=UTC)
TURN = PersistentTurn(mode="client", deadline=OPENED + timedelta(hours=24))
BRIEFED = TURN.deadline.isoformat()


def _row(state, minutes, *, turn=TURN, briefed=BRIEFED):
    return persistent_time_row(
        turn, state, now=OPENED + timedelta(minutes=minutes), opened=OPENED,
        zone="UTC", schema_version=1, briefed=briefed,
    )


def _text(update):
    return str(update["messages"][0].content)


STATE = {"messages": [HumanMessage("x")]}


def test_the_time_follows_every_ten_minutes():
    assert _row(STATE, 9) is None
    first = _row(STATE, 10)
    assert "It is" in _text(first) and "persistent mode" not in _text(first)
    in_view = {"messages": [HumanMessage("x"), *first["messages"]]}
    assert _row(in_view, 19) is None
    assert _row(in_view, 20) is not None


def test_the_brief_comes_back_at_once_after_a_compaction_and_once_only():
    again = _row(STATE, 3, briefed=None)
    assert "persistent mode until" in _text(again) and "It is" in _text(again)
    in_view = {"messages": [HumanMessage("summary"), *again["messages"]]}
    assert _row(in_view, 12, briefed=None) is None
    later = _row(in_view, 13, briefed=None)
    assert "persistent mode" not in _text(later)


def test_a_hosted_turn_and_any_other_turn_get_no_rows():
    assert _row(STATE, 60, turn=PersistentTurn(mode="hosted", deadline=TURN.deadline)) is None
    assert _row(STATE, 60, turn=None) is None


def test_after_a_summary_only_a_lost_brief_is_restated():
    """The call answering from a summary gets the brief back when the summary
    took it, and nothing at all, not even the time, while it is in view."""
    def brief_only(state, minutes, briefed):
        return persistent_time_row(
            TURN, state, now=OPENED + timedelta(minutes=minutes), opened=OPENED,
            zone="UTC", schema_version=1, briefed=briefed, brief_only=True,
        )

    assert brief_only(STATE, 60, BRIEFED) is None
    assert "persistent mode until" in _text(brief_only(STATE, 3, None))
