"""Which cards a turn would find waiting, against real LangGraph checkpoints.

A resume naming a card not in this set is refused, so a wrong answer either
way breaks something a user sees: a card that cannot be answered, or an
answer accepted and dropped.
"""

from __future__ import annotations

import operator
from typing import Annotated, TypedDict

import pytest
from langchain.agents import create_agent
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.types import Command, interrupt

from src.server.utils.checkpoint_helpers import waiting_interrupt_ids

THREAD = "thread-1"
CONFIG = {"configurable": {"thread_id": THREAD}}


class _State(TypedDict):
    messages: Annotated[list, add_messages]
    notes: Annotated[list, operator.add]


def _asking_graph(saver):
    def ask(state):
        interrupt({"question": "which?"})
        return {"messages": [AIMessage(content="answered")]}

    return StateGraph(_State).add_node("ask", ask).add_edge(START, "ask").compile(checkpointer=saver)


async def _waiting(saver) -> set[str]:
    return await waiting_interrupt_ids(saver, THREAD, None)


@pytest.mark.asyncio
async def test_a_card_waits_beneath_a_stops_flush():
    """The flush writes no messages, so the card beneath it still waits."""
    saver = InMemorySaver()
    graph = _asking_graph(saver)
    await graph.ainvoke({"messages": [HumanMessage("go")], "notes": []}, CONFIG)
    (card,) = (await graph.aget_state(CONFIG)).interrupts

    await graph.aupdate_state(CONFIG, {"notes": ["flushed"]})

    assert await _waiting(saver) == {str(card.id)}


@pytest.mark.asyncio
async def test_a_card_raised_again_on_the_flush_is_the_one_that_waits():
    """An answer resumed on the flush re-runs the step, which asks again
    under a new id written on the flush itself: that is the card shown."""
    saver = InMemorySaver()
    graph = _asking_graph(saver)
    await graph.ainvoke({"messages": [HumanMessage("go")], "notes": []}, CONFIG)
    (first,) = (await graph.aget_state(CONFIG)).interrupts
    await graph.aupdate_state(CONFIG, {"notes": ["flushed"]})

    await graph.ainvoke(Command(resume={first.id: "a"}), CONFIG)
    (again,) = (await graph.aget_state(CONFIG)).interrupts

    assert again.id != first.id
    assert await _waiting(saver) == {str(again.id)}


class _Model(GenericFakeChatModel):
    def bind_tools(self, tools, **kwargs):
        return self


@tool("get_quote")
def _quote(symbol: str) -> str:
    """A tool that finishes."""
    return f"quote {symbol}"


@tool("ask_user")
def _ask(question: str) -> str:
    """A question the user answers."""
    return str(interrupt({"question": question}))


@pytest.mark.asyncio
async def test_a_card_answered_by_an_update_no_longer_waits():
    """A thread that ran a tool step before the card: the answering update
    leaves the node bookkeeping as its parent's, and only the messages it
    wrote say the step ended."""
    saver = InMemorySaver()
    agent = create_agent(
        _Model(
            messages=iter(
                [
                    AIMessage(content="", tool_calls=[{"name": "get_quote", "args": {"symbol": "A"}, "id": "q", "type": "tool_call"}]),
                    AIMessage(content="", tool_calls=[{"name": "ask_user", "args": {"question": "?"}, "id": "c", "type": "tool_call"}]),
                ]
            )
        ),
        tools=[_quote, _ask],
        checkpointer=saver,
    )
    await agent.ainvoke({"messages": [HumanMessage("go")]}, CONFIG)
    assert await _waiting(saver)

    await agent.aupdate_state(
        CONFIG,
        {"messages": [ToolMessage(content="set aside", tool_call_id="c", name="ask_user", status="error")]},
        as_node="tools",
    )

    assert await _waiting(saver) == set()


@pytest.mark.asyncio
async def test_of_parallel_cards_only_the_unanswered_one_waits():
    """One of two parallel questions answered: its task finished on the same
    checkpoint where its card is still recorded, so only the other waits."""
    saver = InMemorySaver()
    asks = [
        {"name": "ask_user", "args": {"question": q}, "id": f"c-{q}", "type": "tool_call"}
        for q in ("a", "b")
    ]
    agent = create_agent(
        _Model(messages=iter([AIMessage(content="", tool_calls=asks), AIMessage(content="done")])),
        tools=[_ask],
        checkpointer=saver,
    )
    await agent.ainvoke({"messages": [HumanMessage("go")]}, CONFIG)
    first, second = (await agent.aget_state(CONFIG)).interrupts

    await agent.ainvoke(Command(resume={first.id: "x"}), CONFIG)

    assert await _waiting(saver) == {str(second.id)}
