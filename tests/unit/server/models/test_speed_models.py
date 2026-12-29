"""The phone app still asks for a speed as ``fast_mode`` and reads it back."""

import pytest
from pydantic import ValidationError

from src.server.models.chat import ChatRequest
from src.server.models.speed import ShowsSpeed


@pytest.mark.parametrize(
    ("sent", "speed"),
    [
        ({}, None),
        ({"fast_mode": True}, "fast"),
        ({"fast_mode": False}, "standard"),
        ({"fast_mode": None}, None),
        ({"fast_mode": "false"}, "standard"),
        # One that sends both means the one that can say Flex.
        ({"fast_mode": False, "speed": "flex"}, "flex"),
    ],
)
def test_a_send_says_its_speed_either_way(sent, speed):
    assert ChatRequest(messages=[], **sent).speed == speed


def test_a_fast_mode_that_is_no_yes_or_no_is_refused():
    with pytest.raises(ValidationError):
        ChatRequest(messages=[], fast_mode="maybe")


@pytest.mark.parametrize(("speed", "fast"), [(None, None), ("fast", True), ("standard", False), ("flex", False)])
def test_a_response_still_says_whether_it_is_fast(speed, fast):
    assert ShowsSpeed(speed=speed).model_dump() == {"speed": speed, "fast_mode": fast}
