"""A wakeup's notices after the fact: a wake turn's query replays typed
``wakeup`` with the notices it delivered, and one a live turn took in replays
from the checkpoint inside the steering message that carried it."""

from __future__ import annotations

import pytest
from langchain_core.messages import AIMessage, HumanMessage

from src.server.services.history.projector import (
    history_events_to_sse,
    messages_to_history_events,
)
from src.server.services.history.replay.items import _user_message_item

_NOTICES = {
    "v": 1,
    "notices": [
        {
            "wakeup_id": "33333333-3333-3333-3333-333333333333",
            "short_id": "w_3f2a",
            "label": "NVDA pullback entry",
            "kind": "cron",
            "notice": "fire",
            "seq": 7,
            "total": 24,
            "last": False,
            "skipped": 0,
            "fired_at": "2026-10-20T14:30:00+00:00",
            "timezone": "America/New_York",
            "cron": "*/5 10-15 * * 1-5",
            "price": None,
            "order": None,
        }
    ],
}


def test_a_wake_turns_query_replays_as_a_wakeup_with_its_notices():
    item = _user_message_item(
        "t-1",
        {
            "type": "wakeup",
            "turn_index": 3,
            "content": "<wakeup>\nCheck 7 of 24.\n</wakeup>",
            "metadata": {"msg_type": "agent", "wakeup": _NOTICES},
        },
    )

    data = item["data"]
    assert item["event"] == "user_message"
    assert data["query_type"] == "wakeup"
    assert data["metadata"]["wakeup"] == _NOTICES


def test_a_notice_a_live_turn_took_in_replays_from_the_checkpoint():
    steering = HumanMessage(
        id="m-steer",
        content="<wakeup>\nCheck 7 of 24.\n</wakeup>",
        additional_kwargs={
            "lc_source": "steering",
            "steering_delivered": {
                "count": 0,
                "messages": [
                    {"content": "", "wakeup": _NOTICES["notices"][0], "timestamp": 1.0}
                ],
            },
        },
    )
    events = messages_to_history_events(
        [
            HumanMessage(id="m-0", content="watch NVDA"),
            steering,
            AIMessage(content="ok"),
        ]
    )

    sse = history_events_to_sse(events, thread_id="t-1")

    delivered = [i for i in sse if i["event"] == "steering_delivered"]
    assert len(delivered) == 1
    assert delivered[0]["data"]["messages"][0]["wakeup"] == _NOTICES["notices"][0]
    # The notice never shows up as something the user typed.
    assert not any(i["event"] == "user_message" for i in sse)


def _bot_turn_response(status, metadata):
    return {
        "conversation_response_id": "11111111-1111-1111-1111-111111111111",
        "status": status,
        "metadata": metadata,
    }


@pytest.mark.parametrize(
    "status, metadata, expected",
    [
        # The settle stamped it: the chat draws nothing of it.
        ("completed", {"posted_nothing": True}, True),
        # Settled without the stamp: what it wrote is shown.
        ("completed", {}, False),
        # A stop the finalize adopted keeps a stamp it no longer means.
        ("cancelled", {"posted_nothing": True}, False),
        ("error", {}, False),
    ],
)
def test_a_settled_turn_says_whether_the_chat_draws_it(status, metadata, expected):
    """The server is the one authority on which turns are silent, so a
    settled turn's replay carries its verdict either way."""
    item = _user_message_item(
        "t-1",
        {"type": "wakeup", "turn_index": 3, "content": "", "metadata": {}},
        _bot_turn_response(status, metadata),
    )
    assert item["data"]["posted_nothing"] is expected


def test_a_running_turn_carries_no_verdict_yet():
    item = _user_message_item(
        "t-1",
        {"type": "wakeup", "turn_index": 3, "content": "", "metadata": {}},
        _bot_turn_response("in_progress", {}),
    )
    assert "posted_nothing" not in item["data"]
