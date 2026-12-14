"""The origin a turn is built with: what it names, and when the run line may
say the dispatching thread is told (``message_agent`` bound)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest

from src.server.services.turn_origin import (
    REPORTS_BACK_CLAUSE,
    origin_thread_handles,
    turn_origin,
)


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


@pytest.mark.asyncio
async def test_a_handle_shows_only_for_a_thread_the_sender_may_see():
    """Regression: a session states its own turn's origin, so the thread it
    names may be anyone's. Only one the sender may see shows by its handle,
    whose words come from its title; any other shows by the id it gave."""
    own, foreign = str(uuid4()), str(uuid4())
    held = {own: "own-words-1234", foreign: "secret-words-5678"}

    async def visible(caller, *, shared_workspace_ids, handle=None, thread_id=None):
        if caller != "u-1" or thread_id != own:
            return []
        return [
            {"thread_id": own, "workspace_id": "w-1", "title": "T", "handle": held[own], "own": True}
        ]

    db = "src.server.database.thread_handles"
    with (
        patch(f"{db}.current_handles", AsyncMock(return_value=held)),
        patch(f"{db}.visible", side_effect=visible),
        patch(
            "src.server.services.shared_workspaces.feed.reach_of",
            AsyncMock(return_value=None),
        ),
    ):
        sent = _request("agent", agent="chief_of_staff", id_=foreign)
        assert await origin_thread_handles(sent, None, "u-1") == {}
        saved = _request("automation", id_="a-1")
        assert await origin_thread_handles(saved, own, "u-1") == {own: "own-words-1234"}
