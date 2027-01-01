"""Fixtures and fakes shared by the secretary tool suite.

The names below are imported via ``from .conftest import ...``: a hand-off's
tool call and its decoded answer, and fakes that stand in for the background
dispatch POST.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, patch

import pytest


@pytest.fixture(autouse=True)
def _no_committed_texts():
    """No test reaches the stored slices or the checkpoints: no turn has a
    committed text to read unless a test patches one in."""
    from src.server.services.history.committed import CommittedTexts

    with patch(
        "src.server.services.history.committed.read_committed_texts",
        AsyncMock(return_value=CommittedTexts({}, frozenset())),
    ):
        yield


def hand_off_call(args: dict, call_id: str = "call_test") -> dict:
    """Build a ToolCall-shaped dict so ``ainvoke`` injects ``tool_call_id``."""
    # ``state`` is what the graph injects; nothing here was approved in advance.
    return {
        "name": "delegate_to_analyst",
        "args": {**args, "state": {}},
        "id": call_id,
        "type": "tool_call",
    }


def hand_off_payload(result) -> dict:
    """Decode the JSON body of the ToolMessage carried by the Command."""
    return json.loads(result.update["messages"][0].content)


class FakeResp:
    def __init__(self, status: int = 200, body: dict | None = None) -> None:
        self.status = status
        self._body = body if body is not None else {"status": "dispatched"}

    async def __aenter__(self) -> "FakeResp":
        return self

    async def __aexit__(self, *_exc) -> bool:
        return False

    async def json(self) -> dict:
        return self._body


class FakeSession:
    """An ``aiohttp.ClientSession`` whose post answers ``resp`` or raises
    ``post_exc``."""

    def __init__(
        self, resp: FakeResp | None = None, post_exc: Exception | None = None
    ) -> None:
        self._resp = resp
        self._post_exc = post_exc

    async def __aenter__(self) -> "FakeSession":
        return self

    async def __aexit__(self, *_exc) -> bool:
        return False

    def post(self, *_args, **_kwargs) -> FakeResp:
        if self._post_exc is not None:
            raise self._post_exc
        return self._resp
