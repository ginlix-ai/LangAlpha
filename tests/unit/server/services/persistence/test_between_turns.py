"""The usage row of a one-shot call made for a thread: what it holds, who it
is recorded as, and when it is charged."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage

from src.server.services import thread_agent
from src.server.services.llm import service
from src.server.services.persistence.between_turns import BetweenTurns
from src.server.services.shared_workspaces import turn


class _Model(GenericFakeChatModel):
    async def _agenerate(self, *args, **kwargs):
        result = await super()._agenerate(*args, **kwargs)
        await asyncio.sleep(0)
        return result


def _answer():
    return AIMessage(
        "ok",
        usage_metadata={"input_tokens": 1000, "output_tokens": 100, "total_tokens": 1100},
        response_metadata={"model_name": "deepseek-flash"},
    )


@pytest.fixture
def rows(monkeypatch):
    """The usage rows inserted, on a thread of a workspace ``h-1`` owns."""
    from src.server.database import conversation, pool

    written = []

    class _Conn:
        def transaction(self):
            return self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    async def insert(data, conn=None):
        written.append(data)

    monkeypatch.setattr(pool, "get_db_connection", _Conn)
    monkeypatch.setattr(conversation, "create_usage_record", insert)
    monkeypatch.setattr(
        thread_agent, "thread_route",
        AsyncMock(return_value=({"workspace_id": "ws-1"}, SimpleNamespace(owner_id="h-1"))),
    )
    monkeypatch.setattr(
        turn.TurnIdentity, "of", AsyncMock(return_value=SimpleNamespace(recorded_as="u-seat")),
    )
    return written


async def _complete(monkeypatch, use, model=None):
    model = model or _Model(messages=iter([_answer()]))
    monkeypatch.setattr(
        service, "resolve_llm_config",
        AsyncMock(return_value=SimpleNamespace(
            llm_client=model, llm=SimpleNamespace(name="m", background="m"), credential_source="platform",
        )),
    )
    return await service.LLMService(agent_config=None).complete(
        user_id="u-1", user_prompt="q", between_turns=use,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("payer", ["credits", "server_key"])
async def test_a_call_beside_a_charged_reply_is_charged_on_a_row_of_its_own(monkeypatch, rows, payer):
    assert await _complete(monkeypatch, BetweenTurns("t-1", "thread_title", payer)) == "ok"

    (row,) = rows
    assert row["conversation_thread_id"] == "t-1"
    assert row["workspace_id"] == "ws-1"
    assert row["user_id"] == "u-seat"
    assert row["token_usage"]["between_turns"] == "thread_title"
    assert row["token_usage"]["by_model"]["deepseek-flash"]["input_tokens"] == 1000
    assert row["total_credits"] == row["token_credits"] > 0
    assert row["credit_exempt"] is False
    # Sent with tracing off, which a check of calls against traces has to know.
    assert row["token_usage"]["untraced"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("payer", ["own_key", "subscription", "local", None])
async def test_beside_any_other_reply_the_spend_is_recorded_and_not_charged(monkeypatch, rows, payer):
    await _complete(monkeypatch, BetweenTurns("t-1", "prompt_suggestion", payer))

    (row,) = rows
    assert row["total_credits"] == row["token_credits"] == 0
    assert row["credit_exempt"] is True
    assert row["token_usage"]["platform_cost"] > 0


@pytest.mark.asyncio
async def test_a_row_that_cannot_be_written_costs_the_caller_nothing(monkeypatch, rows):
    monkeypatch.setattr(thread_agent, "thread_route", AsyncMock(side_effect=RuntimeError("thread gone")))

    assert await _complete(monkeypatch, BetweenTurns("t-1", "thread_title", "credits")) == "ok"
    assert rows == []


@pytest.mark.asyncio
async def test_a_call_for_no_thread_is_recorded_nowhere(monkeypatch, rows):
    await _complete(monkeypatch, None)

    assert rows == []
