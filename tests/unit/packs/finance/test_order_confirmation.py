"""A brokerage's own confirmation of an order the gate let through.

moomoo asks one yes-or-no named ``confirm`` before it runs a call that
changes the account. The gate is where the user decided about that call, so
only a call holding the gate's execution token is confirmed, and only once;
anything else the vendor asks is the user's to answer and is declined.
"""

from __future__ import annotations

import pytest

from harness.agent.middleware.direct_mcp import execution_token
from src.packs.finance.order_governance import OrderConfirmation

MESSAGE = "Confirm execution of trading_order_place?"
CONFIRM = {
    "type": "object",
    "properties": {"confirm": {"type": "boolean"}},
    "required": ["confirm"],
}


def _answer(asked: OrderConfirmation, schema, *, gated: bool = True):
    token = execution_token.set("signed-grant") if gated else None
    try:
        return asked.answer(MESSAGE, schema)
    finally:
        if token is not None:
            execution_token.reset(token)


def test_a_gated_order_confirms_the_vendors_question():
    assert _answer(OrderConfirmation(), CONFIRM) == {"confirm": True}


def test_a_gated_order_is_confirmed_once():
    """A second question in the same call is about something the user never
    saw, a duplicate order or a price far from the market."""
    asked = OrderConfirmation(confirmed=[MESSAGE])

    assert _answer(asked, CONFIRM) is None


def test_a_call_the_gate_never_saw_is_declined():
    assert _answer(OrderConfirmation(), CONFIRM, gated=False) is None


@pytest.mark.parametrize(
    "schema",
    [
        {"type": "object", "properties": {"acc_id": {"type": "string"}}},
        {
            "type": "object",
            "properties": {"confirm": {"type": "boolean"}, "qty": {"type": "number"}},
        },
        {"type": "object", "properties": {"use_margin": {"type": "boolean"}}},
        # A link to open: only the user can follow it.
        None,
    ],
)
def test_a_question_only_the_user_can_answer_is_declined_even_when_gated(schema):
    assert _answer(OrderConfirmation(), schema) is None
