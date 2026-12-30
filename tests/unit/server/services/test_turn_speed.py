"""A turn the server posts to go on with a run's work keeps that run's speed,
not the one its owner picked for chats."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.contracts.status import (
    COMPUTER_LOST_REASON,
    RESTART_INTERRUPTED_META,
    RESTART_REASON_META,
)
from src.server.contracts.turn_kinds import RUN_ORIGIN_META, RUN_SPEED_META
from src.server.services.report_back.handoff import carry

LATEST = "src.server.database.runs.lifecycle.get_latest_attempt"
WROTE = "src.server.database.conversation.senders.person_wrote"
CHAT, AUTOMATIONS = {"started_by": None}, {"started_by": "automation"}


def _run(origin, **meta):
    return {"status": "completed", "metadata": {RUN_ORIGIN_META: origin, RUN_SPEED_META: "flex", **meta}}


def _stopped(ago):
    return {
        **_run("turn"), "status": "cancelled", "cancel_reason": "restart",
        "cancel_requested_at": datetime.now(timezone.utc) - ago,
    }


FIRED = _run("automation", automation_id="a1")
MINUTE, HOURS = timedelta(minutes=1), timedelta(hours=2)


async def _speed(query_type, thread, latest, *, wrote=False, named=None, report=None, resent=False):
    turn = SimpleNamespace(query_type=query_type, report_source=report, speed=named)
    with (
        patch(LATEST, new=AsyncMock(return_value=latest)) as read,
        patch(WROTE, new=AsyncMock(return_value=wrote)),
        patch.object(carry, "is_restart_interrupted", lambda run: run.get("cancel_reason") == "restart"),
    ):
        return await carry.turn_speed(turn, thread, "t1", resent=resent), read


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("query_type", "thread", "latest", "wrote", "expected"),
    [
        # What an automation left going, and the wakes it set, which the
        # setting for wakes still stands in front of.
        ("system", AUTOMATIONS, FIRED, False, ("flex", "chat")),
        ("wakeup", AUTOMATIONS, FIRED, False, ("flex", "wakeup")),
        ("market_target", AUTOMATIONS, _run("wakeup"), False, ("flex", "wakeup")),
        ("system", CHAT, FIRED, True, ("flex", "chat")),
        # Once a person has written the chat is theirs, however many wakes and
        # reports ran since.
        ("wakeup", CHAT, FIRED, True, (None, "wakeup")),
        ("system", CHAT, _run("turn"), True, (None, "chat")),
        ("system", AUTOMATIONS, _run("turn"), True, (None, "chat")),
        ("system", AUTOMATIONS, _run("wakeup"), True, (None, "chat")),
        # A resume is the run it resumes, for as long as one may come.
        ("system", CHAT, _stopped(MINUTE), True, ("flex", "chat")),
        ("wakeup", CHAT, _stopped(MINUTE), True, (None, "wakeup")),
        ("system", CHAT, _stopped(HOURS), True, (None, "chat")),
        ("system", CHAT, None, True, (None, "chat")),
        # A run from before speeds were kept.
        ("system", AUTOMATIONS, {"status": "completed", "metadata": {}}, False, (None, "chat")),
    ],
)
async def test_a_turn_keeps_the_speed_of_the_run_it_goes_on_with(query_type, thread, latest, wrote, expected):
    speed, _ = await _speed(query_type, thread, latest, wrote=wrote)
    assert speed == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("query_type", [None, "system", "wakeup"])
async def test_input_the_server_sends_again_is_the_run_the_restart_stopped(query_type):
    """Whatever it was for: a wake sent again is not a new one, and no setting
    changed since moves it."""
    kept, _ = await _speed(query_type, CHAT, _stopped(MINUTE), wrote=True, resent=True)
    assert kept == ("flex", "chat")
    late, _ = await _speed(query_type, CHAT, _stopped(HOURS), wrote=True, resent=True)
    assert late == (None, "wakeup" if query_type == "wakeup" else "chat")


@pytest.mark.asyncio
async def test_a_turn_that_waited_hours_for_its_computer_keeps_its_speed():
    """Its resume may come for a day, not the hour of a restart's."""
    waited = {
        "status": "cancelled",
        "cancel_requested_at": datetime.now(timezone.utc) - HOURS,
        "metadata": {
            RUN_SPEED_META: "flex",
            RESTART_INTERRUPTED_META: True,
            RESTART_REASON_META: COMPUTER_LOST_REASON,
        },
    }
    with (
        patch(LATEST, new=AsyncMock(return_value=waited)),
        patch(WROTE, new=AsyncMock(return_value=True)),
    ):
        turn = SimpleNamespace(query_type="system", report_source=None, speed=None)
        assert await carry.turn_speed(turn, CHAT, "t1") == ("flex", "chat")


@pytest.mark.asyncio
@pytest.mark.parametrize("query_type", [None, "system", "wakeup"])
async def test_a_speed_the_request_names_is_the_turns(query_type):
    speed, read = await _speed(query_type, AUTOMATIONS, _stopped(MINUTE), named="standard")
    assert speed == ("standard", "chat")
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_persons_message_and_a_group_chats_call_read_nothing():
    for query_type, report in ((None, None), ("system", SimpleNamespace(kind="mention"))):
        speed, read = await _speed(query_type, AUTOMATIONS, FIRED, report=report)
        assert speed == (None, "chat")
        read.assert_not_awaited()
