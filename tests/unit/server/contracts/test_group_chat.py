"""The one Python test of a group chat and the one refusal a turn gets."""

import pytest
from fastapi import HTTPException

from src.server.contracts.group_chat import (
    TURN_REFUSED,
    is_group_chat,
    refuse_turn,
    turn_refusal,
)


@pytest.mark.parametrize(
    ("row", "expected"),
    [({"group_chat": True}, True), ({"group_chat": False}, False), ({}, False), (None, False)],
)
def test_a_thread_is_a_group_chat_only_when_its_row_says_so(row, expected):
    assert is_group_chat(row) is expected


def test_the_refusal_is_a_409_a_client_reads_by_code_and_type():
    refusal = turn_refusal()
    assert isinstance(refusal, HTTPException) and refusal.status_code == 409
    assert refusal.detail["code"] == refusal.detail["type"] == TURN_REFUSED == "group_chat"
    assert refusal.detail["message"] and str(refusal) == refusal.detail["message"]


def test_refusing_a_turn_raises_for_a_group_chat_and_passes_any_other():
    with pytest.raises(HTTPException) as caught:
        refuse_turn({"group_chat": True})
    assert caught.value.detail["code"] == "group_chat"
    refuse_turn({"group_chat": False})
    refuse_turn(None)
