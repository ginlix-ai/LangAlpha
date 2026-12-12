"""The origin a turn is built with: what it names, and when the run line may
say the dispatching thread is told (``message_agent`` bound)."""

from __future__ import annotations

from types import SimpleNamespace

from src.server.services.turn_origin import REPORTS_BACK_CLAUSE, turn_origin


def _request(origin_type, *, agent=None, id_=None, name=None, home=None):
    origin = (
        None
        if origin_type is None
        else SimpleNamespace(type=origin_type, agent=agent, id=id_, name=name)
    )
    return SimpleNamespace(origin=origin, origin_home_thread_id=home)


def test_a_persons_turn_has_no_origin():
    assert turn_origin(_request(None)) is None


def test_a_hand_off_carries_the_sentence_only_when_wired_and_bound():
    wired = _request("agent", agent="chief_of_staff", id_="t-1", home="t-1")
    assert turn_origin(wired).reports_back == REPORTS_BACK_CLAUSE
    assert turn_origin(wired, own_data=False).reports_back is None

    unwired = _request("agent", agent="chief_of_staff", id_="t-1")
    origin = turn_origin(unwired)
    assert origin.reports_back is None
    assert origin.thread_id == "t-1"


def test_an_automation_names_itself_and_its_saving_thread():
    origin = turn_origin(
        _request("automation", id_="a-1", name="Nightly"), saved_from="t-2"
    )
    assert (origin.kind, origin.name, origin.saved_from, origin.thread_id) == (
        "automation",
        "Nightly",
        "t-2",
        None,
    )
