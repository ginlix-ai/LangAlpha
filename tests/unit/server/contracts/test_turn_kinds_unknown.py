"""A query type this server does not know, left by a pack that is no longer
on disk, is drawn as a notice: text nobody here can vouch for is never shown
as the person's own. And this server writes no such type itself."""

from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.contracts.turn_kinds import (
    KNOWN_QUERY_TYPES,
    NOTIFICATION_QUERY_TYPES,
    USER_QUERY_TYPES,
    is_notification_type,
    posted_by_server,
)
from src.server.services.history.replay.items import _user_message_item
from src.server.services.share_redaction import ShareRedaction

UNKNOWN = "tide_alert"


def _query(query_type: str) -> dict:
    return {
        "turn_index": 2,
        "content": "<tide-alert>the agent's own prompt</tide-alert>",
        "type": query_type,
        "created_at": "2026-12-01T00:00:00+00:00",
        "metadata": {},
    }


@pytest.mark.parametrize("query_type", sorted(KNOWN_QUERY_TYPES))
def test_every_known_type_reads_as_it_did(query_type):
    assert is_notification_type(query_type) == (query_type in NOTIFICATION_QUERY_TYPES)


def test_the_types_split_into_a_persons_and_the_servers():
    assert USER_QUERY_TYPES.isdisjoint(NOTIFICATION_QUERY_TYPES)
    assert not is_notification_type(None)
    assert is_notification_type(UNKNOWN)
    assert posted_by_server(UNKNOWN, None) and not posted_by_server(UNKNOWN, "slack")


def test_an_unknown_type_replays_as_a_notification():
    data = _user_message_item("t-1", _query(UNKNOWN))["data"]
    assert data["query_type"] == UNKNOWN
    assert "query_type" not in _user_message_item("t-1", _query("initial"))["data"]


def test_a_share_shows_none_of_an_unknown_types_text():
    redaction = ShareRedaction([])
    assert redaction.query(_query(UNKNOWN))[0] == ""
    assert redaction.query(_query("initial"))[0] == _query("initial")["content"]


@pytest.mark.asyncio
async def test_a_query_row_of_an_unknown_type_is_refused(mock_db_connection, mock_cursor):
    from src.server.database.conversation import create_query

    with pytest.raises(ValueError, match="'tide_alert' is not one this server writes"):
        await create_query(
            conversation_query_id="q-1",
            conversation_thread_id="t-1",
            turn_index=0,
            content="hi",
            query_type=UNKNOWN,
        )
    mock_cursor.execute.assert_not_called()


@pytest.mark.asyncio
async def test_a_turn_of_an_unknown_type_is_not_run_again():
    from src.server.services.runs.pending_input import PendingInput, input_rerun_request

    failed = {"conversation_response_id": "run-1", "turn_index": 2, "metadata": {}}
    with (
        patch(
            "src.server.database.conversation.queries.get_query_at_turn",
            new=AsyncMock(return_value=_query(UNKNOWN)),
        ),
        patch("src.server.database.runs.resume_input.read", new=AsyncMock(return_value=None)),
    ):
        with pytest.raises(HTTPException) as e:
            await input_rerun_request(
                "t-1", failed, PendingInput(None), workspace_id="ws-1", body=None
            )
    assert e.value.status_code == 409
    assert e.value.detail["code"] == "not_retryable"


@pytest.mark.asyncio
async def test_a_wakeup_of_a_kind_nothing_here_fires_is_not_armed():
    from src.server.database.wakeups import arm
    from src.server.database.wakeups.arm import WakeupSpec

    connect = AsyncMock()
    with patch.object(arm, "get_db_connection", connect):
        with pytest.raises(ValueError, match=r"\['tide'\] are not fired on this server"):
            await arm.arm_wakeups("t-1", "u-1", [WakeupSpec(kind="tide")])
    connect.assert_not_called()
