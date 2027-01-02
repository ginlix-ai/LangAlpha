"""A yes or no question judged by a provider: what is sent, what counts as an
answer, and what the caller is told when nobody can judge it."""

from unittest.mock import AsyncMock

import pytest

from src.tools.web.decide import run_decide
from src.tools.web.providers import parallel
from src.tools.web.types import WebErrorType, WebToolError
from src.utils.tracking.tool_usage import ToolUsageTracker, set_tool_tracker

ANSWER = {"answers": {"q": {"noul": 0.91}}, "citations": [{"title": "Reuters", "url": "https://r.example/a"}, {"title": "no url"}]}


@pytest.fixture
def answers(monkeypatch):
    def install(data):
        async def decide(self, question, context):
            return data

        monkeypatch.setenv("PARALLEL_API_KEY", "test-key")
        monkeypatch.setattr(parallel.ParallelAPI, "decide", decide)

    return install


@pytest.mark.asyncio
async def test_a_decision_carries_its_likelihood_and_sources_and_is_tracked(answers):
    answers(ANSWER)
    tracker = ToolUsageTracker()
    set_tool_tracker(tracker)
    try:
        decision = await run_decide("Has X happened?", context="now")
    finally:
        set_tool_tracker(None)
    assert (decision.likelihood, decision.sources) == (0.91, (("Reuters", "https://r.example/a"),))
    assert sum(tracker.usage.values()) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("data", [{}, {**ANSWER, "citations": []}, {**ANSWER, "answers": {"q": {"noul": None}}}])
async def test_an_answer_with_no_likelihood_or_no_source_is_none(answers, data):
    answers(data)
    with pytest.raises(WebToolError) as e:
        await run_decide("Has X happened?", context="now")
    assert e.value.error.type is WebErrorType.EMPTY


@pytest.mark.asyncio
@pytest.mark.parametrize("data", [ValueError("not JSON"), [], {"answers": [1]}, {**ANSWER, "citations": ["x"]}])
async def test_an_answer_that_cannot_be_read_is_the_providers_failure(answers, monkeypatch, data):
    """The caller then judges it another way, as it does when a call fails."""
    answers(data)
    if isinstance(data, Exception):
        monkeypatch.setattr(parallel.ParallelAPI, "decide", AsyncMock(side_effect=data))
    with pytest.raises(WebToolError) as e:
        await run_decide("Has X happened?", context="now")
    assert e.value.error.type is WebErrorType.PROVIDER_ERROR


@pytest.mark.asyncio
async def test_with_no_key_the_caller_is_told_to_judge_it_another_way(monkeypatch):
    monkeypatch.delenv("PARALLEL_API_KEY", raising=False)
    with pytest.raises(WebToolError):
        await run_decide("Has X happened?", context="now")
