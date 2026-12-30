"""A reply cut off at its limit never runs the call it was cut off in.

LangChain closes the partial arguments into a valid call at any cut point, so
without the guard the first half of a file is written as the file.
"""

from __future__ import annotations

import json

import pytest
from langchain.agents import create_agent
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import (
    AIMessage,
    AIMessageChunk,
    HumanMessage,
    ToolMessage,
    message_chunk_to_message,
)
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import tool

from harness.agent.limits import is_refusal
from harness.agent.middleware import RepeatCallGuardMiddleware, UnfinishedCallMiddleware
from harness.agent.pending_calls import pending_calls, runnable_calls
from src.llms.reply_end import early_end, leading_note, noted_text

ARGS = json.dumps({"path": "a.md", "content": "Revenue grew 12% and margins held."})


def _chunks(*calls: tuple[str, str], end: str):
    for index, (call_id, args) in enumerate(calls):
        yield AIMessageChunk(
            content="",
            tool_call_chunks=[
                {"name": "Write", "args": args, "id": call_id, "index": index, "type": "tool_call_chunk"}
            ],
        )
    yield AIMessageChunk(content="", response_metadata={"normalized_finish_reason": end})


class _Scripted(BaseChatModel):
    replies: list
    seen: list = []

    @property
    def _llm_type(self) -> str:
        return "scripted"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.seen.append(messages)
        reply = self.replies[min(len(self.seen), len(self.replies)) - 1]
        joined = sum(reply[1:], reply[0])
        return ChatResult(generations=[ChatGeneration(message=message_chunk_to_message(joined))])


DONE = [AIMessageChunk(content="Done.", response_metadata={"normalized_finish_reason": "stop"})]


async def _run(*replies):
    written: list[str] = []

    @tool
    def Write(path: str, content: str = "") -> str:
        """Write a file."""
        written.append(content)
        return "saved"

    model = _Scripted(replies=[list(reply) for reply in replies], seen=[])
    agent = create_agent(
        model,
        tools=[Write],
        middleware=[UnfinishedCallMiddleware(), RepeatCallGuardMiddleware()],
    )
    state = await agent.ainvoke({"messages": [HumanMessage("Save it.")]})
    return written, state["messages"], model


@pytest.mark.asyncio
async def test_a_call_cut_off_mid_argument_is_answered_not_run():
    written, messages, model = await _run(
        _chunks(("c1", ARGS[:50]), end="length"), _chunks(("c2", ARGS), end="tool_call"), DONE
    )

    assert written == ["Revenue grew 12% and margins held."]
    refused = next(m for m in messages if isinstance(m, ToolMessage))
    assert refused.tool_call_id == "c1" and refused.status == "error" and is_refusal(refused)
    # The model reads why before it calls again.
    assert model.seen[1][-1].content == refused.content


@pytest.mark.asyncio
async def test_the_calls_ahead_of_the_cut_one_still_run():
    written, messages, _ = await _run(
        _chunks(("c1", ARGS), ("c2", ARGS[:50]), end="length"), DONE
    )

    assert written == ["Revenue grew 12% and margins held."]
    assert [m.status for m in messages if isinstance(m, ToolMessage)] == ["success", "error"]


@pytest.mark.asyncio
async def test_a_declined_reply_runs_none_of_its_calls():
    written, _, _ = await _run(_chunks(("c1", ARGS), ("c2", ARGS), end="refusal"), DONE)

    assert written == []


@pytest.mark.asyncio
async def test_a_model_that_keeps_being_cut_off_ends_the_run():
    written, _, model = await _run(_chunks(("c1", ARGS[:50]), end="length"))

    assert written == []
    assert len(model.seen) == 3


def test_an_unfinished_call_is_pending_but_never_put_to_an_approval():
    calls = [{"name": "place_order", "args": {}, "id": i, "type": "tool_call"} for i in ("c1", "c2")]
    cut = AIMessage("", tool_calls=calls, response_metadata={"normalized_finish_reason": "length"})

    assert [c["id"] for c in pending_calls([cut])[1]] == ["c1", "c2"]
    assert [c["id"] for c in runnable_calls([cut])[1]] == ["c1"]


@pytest.mark.parametrize(
    ("reason", "end"),
    [
        ("length", "length"),
        ("context_exceeded", "length"),
        ("refusal", "refusal"),
        ("content_filter", "refusal"),
        ("stop", None),
        ("tool_call", None),
        ("other", None),
    ],
)
def test_how_a_reply_ended(reason, end):
    assert early_end({"normalized_finish_reason": reason}) == end


def test_a_client_with_only_the_raw_reason_is_read_by_it():
    assert early_end({"finish_reason": "length"}) == "length"
    assert early_end({"finish_reason": "tool_calls"}) is None


def test_a_reply_that_says_nothing_of_its_end_reads_as_finished():
    assert early_end({"stop_reason": None}) is None
    assert early_end(None) is None


def test_half_an_answer_says_so():
    cut = AIMessage("Half", response_metadata={"normalized_finish_reason": "length"})
    whole = AIMessage("Whole", response_metadata={"normalized_finish_reason": "stop"})

    assert noted_text(cut, "Half").endswith("]\n\nHalf")
    assert leading_note(noted_text(cut, "Half"))
    assert noted_text(whole, "Whole") == "Whole" and leading_note("Whole") is None
