"""A ``Reply`` between turns: one more message on the thread's own request,
sent only where the turn's last answer shows the prompt cache is warm."""

from __future__ import annotations

import pytest
from langchain.agents import create_agent
from langchain.agents.middleware.types import AgentMiddleware
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.checkpoint.memory import InMemorySaver

from harness.agent.middleware.compaction import CacheCold, Reply, ask_between_turns
from harness.agent.middleware.compaction.compact import Summarizer
from harness.agent.middleware.compaction.middleware import CompactionMiddleware
from harness.agent.middleware.compaction.offloading import record_offloads
from harness.agent.middleware.compaction.rebuild import LAST_ANSWER_KEY, TurnStartRebuilds

pytestmark = pytest.mark.asyncio

_THREAD = {"configurable": {"thread_id": "t-1"}}


class _Sent(AgentMiddleware):
    def __init__(self) -> None:
        super().__init__()
        self.requests: list = []

    async def awrap_model_call(self, request, handler):
        self.requests.append(request)
        return await handler(request)


def _answer(text: str, *, tokens: int = 1000, **details: int) -> AIMessage:
    usage = {"input_tokens": tokens, "output_tokens": 5, "total_tokens": tokens + 5}
    if details:
        usage["input_token_details"] = details
    return AIMessage(text, usage_metadata=usage)


def _agent(*answers: AIMessage, system: str = "You are an analyst.", saver=None):
    sent = _Sent()
    summarizer = Summarizer(GenericFakeChatModel(messages=iter([])), limit=100_000, counter=len)
    compaction = CompactionMiddleware(summarizer, token_threshold=10**9, keep_tokens=2)
    return create_agent(
        model=GenericFakeChatModel(messages=iter(answers)),
        tools=[],
        system_prompt=system,
        middleware=[compaction.with_turn_start_rebuilds(TurnStartRebuilds(0)), sent],
        checkpointer=saver,
    ), sent


async def _after_a_turn(answer: AIMessage) -> dict:
    agent, _ = _agent(answer, saver=InMemorySaver())
    await agent.ainvoke({"messages": [HumanMessage("Compare ACME and BETA")]}, _THREAD)
    return dict((await agent.aget_state(_THREAD)).values)


async def _reply(state: dict, **build):
    agent, sent = _agent(_answer("Plot them.", cache_read=990), **build)
    return await ask_between_turns(agent, state, Reply("What next?"), thread_id="t-1"), sent


async def test_a_warm_thread_answers_on_its_own_request():
    state = await _after_a_turn(_answer("ACME led.", cache_read=600, cache_creation=390))

    replied, sent = await _reply(state)

    assert (replied.text, replied.input_tokens, replied.cached_tokens) == ("Plot them.", 1000, 990)
    [request] = sent.requests
    assert [m.text for m in request.messages] == ["Compare ACME and BETA", "ACME led.", "What next?"]


async def _refused(state: dict, **build) -> str:
    agent, sent = _agent(_answer("never sent"), **build)
    with pytest.raises(CacheCold) as cold:
        await ask_between_turns(agent, state, Reply("What next?"), thread_id="t-1")
    assert sent.requests == []
    return cold.value.reason


async def test_a_route_that_reports_no_cache_is_never_asked():
    assert await _refused(await _after_a_turn(_answer("ACME led."))) == "unreported"


async def test_a_turn_that_missed_the_cache_is_not_followed():
    assert await _refused(await _after_a_turn(_answer("ACME led.", cache_read=100))) == "not_cached"


async def test_an_hours_cache_an_earlier_model_wrote_is_not_the_last_answers():
    hour = _answer("ACME led.", ephemeral_1h_input_tokens=990)
    hour.response_metadata = {"model_name": "claude-sonnet-5-6"}
    agent, _ = _agent(hour, _answer("BETA did.", cache_read=990), saver=InMemorySaver())
    for asked in ("Who led?", "And in 2025?"):
        await agent.ainvoke({"messages": [HumanMessage(asked)]}, _THREAD)
    state = dict((await agent.aget_state(_THREAD)).values)
    state[LAST_ANSWER_KEY]["sent"]["requested_at"] -= 241
    assert await _refused(state) == "expired"


async def test_an_answer_as_long_as_the_cache_lives_leaves_nothing_warm():
    """The entry's five minutes run from the request, not from its answer,
    which has only now arrived."""
    state = await _after_a_turn(_answer("ACME led.", cache_read=990))
    state[LAST_ANSWER_KEY]["sent"]["requested_at"] -= 241
    assert await _refused(state) == "expired"


async def test_a_changed_system_prompt_would_miss_so_it_is_not_sent():
    state = await _after_a_turn(_answer("ACME led.", cache_read=990))
    assert await _refused(state, system="You are someone else.") == "request_changed"


async def test_a_thread_from_before_the_reading_is_not_asked():
    state = await _after_a_turn(_answer("ACME led.", cache_read=990))
    state[LAST_ANSWER_KEY] = {k: v for k, v in state[LAST_ANSWER_KEY].items() if k != "sent"}
    assert await _refused(state) == "no_answer"


async def test_an_offload_since_the_answer_changed_what_it_was_cached_for():
    state = await _after_a_turn(_answer("ACME led.", cache_read=990))
    assert await _refused({**state, **record_offloads(state, {"call_1"}, set())}) == "request_changed"
