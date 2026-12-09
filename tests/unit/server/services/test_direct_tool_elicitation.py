"""A vendor's question mid-call on a directly bound tool.

The direct client declares that it can be asked, since a brokerage that
confirms its own orders refuses a client that cannot. Nobody is there to
answer mid-call, so a question is answered only by the rule of the guard that
let the call through (``VendorQuestions.answer``), and declined everywhere
else; either way it is recorded for the guard that settles the call.
"""

from __future__ import annotations

import pytest
from mcp_types import ElicitRequestFormParams, ElicitRequestURLParams

from harness.agent.middleware.direct_mcp import VendorQuestions, vendor_questions
from src.server.services.egress.direct_tools import (
    answer_vendor_elicitation,
    relay_mcp_client,
)
from src.server.services.egress.jsonrpc import asks_for_input

CONFIRM = ElicitRequestFormParams(
    message="Confirm execution of trading_order_place?",
    requested_schema={
        "type": "object",
        "properties": {"confirm": {"type": "boolean"}},
        "required": ["confirm"],
    },
)
LINK = ElicitRequestURLParams(
    message="Enter your trade password",
    url="https://broker.example.com/unlock",
    elicitation_id="unlock-1",
)


class _Yes(VendorQuestions):
    """A guard's rule that says yes to whatever it is shown."""

    def __init__(self) -> None:
        super().__init__()
        self.shown: list[tuple[str, object]] = []

    def answer(self, message, schema):
        self.shown.append((message, schema))
        return {"confirm": True}


async def _answer(params, asked: VendorQuestions | None):
    questions = vendor_questions.set(asked)
    try:
        return await answer_vendor_elicitation(params.message, None, params, None)
    finally:
        vendor_questions.reset(questions)


@pytest.mark.asyncio
async def test_a_call_no_guard_holds_is_declined():
    result = await _answer(CONFIRM, None)

    assert result.action == "decline"


@pytest.mark.asyncio
async def test_with_no_rule_of_its_own_a_guard_declines_and_records_it():
    asked = VendorQuestions()

    result = await _answer(CONFIRM, asked)

    assert result.action == "decline"
    assert asked.declined == [CONFIRM.message] and not asked.confirmed


@pytest.mark.asyncio
async def test_the_guards_rule_answers_and_is_recorded():
    asked = _Yes()

    result = await _answer(CONFIRM, asked)

    assert (result.action, result.content) == ("accept", {"confirm": True})
    assert asked.shown == [(CONFIRM.message, CONFIRM.requested_schema)]
    assert asked.confirmed == [CONFIRM.message]


@pytest.mark.asyncio
async def test_a_link_reaches_the_rule_with_no_schema():
    asked = _Yes()

    await _answer(LINK, asked)

    assert asked.shown == [(LINK.message, None)]


def test_the_relay_client_says_it_can_be_asked():
    client = relay_mcp_client("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", token="t")

    assert client._elicitation_callback is not None


_ASKS = '{"jsonrpc":"2.0","id":1,"result":{"resultType":"input_required","requestState":"s"}}'


@pytest.mark.parametrize(
    ("body", "asks"),
    [
        (_ASKS.encode(), True),
        (f"event: message\ndata: {_ASKS}\n\n".encode(), True),
        # One event's JSON over several data lines, which an SSE reader joins.
        (
            b'event: message\ndata: {"jsonrpc":"2.0","id":1,\r\n'
            b'data: "result":{"resultType":"input_required"}}\r\n\r\n',
            True,
        ),
        # Another request's answer, or one whose id only equals in value.
        (_ASKS.replace('"id":1', '"id":2').encode(), False),
        (_ASKS.replace('"id":1', '"id":"1"').encode(), False),
        (b'{"jsonrpc":"2.0","id":1,"result":{"resultType":"complete","content":[]}}', False),
        (b'{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"x"}}', False),
        (b"not json", False),
    ],
)
def test_asks_for_input(body, asks):
    assert asks_for_input(body, 1) is asks
