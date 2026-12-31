"""A step the retired Flash agent left waiting, resumed by the Chief of Staff,
against real agent graphs.

Flash's threads continue in Home. An agent cannot resume a confirmation for a
tool it does not have, so that step is answered as cancelled. What these pin
is the LangGraph side of that: the update clears the interrupt, keeps the
result of a call that finished beside it, and leaves the next turn a model
call, whether it brings a new message or a stale resume.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from langchain.agents import create_agent
from langchain.agents.middleware import AgentMiddleware
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from harness.agent.state import DeltaAgentState
from src.llms.claude_code import MESSAGE_ID_KEY
from src.server.handlers.chat.agent_change import (
    cancel_tool_calls_it_lacks,
    opens_afresh,
    set_aside_card,
)

CONFIG = {"configurable": {"thread_id": "thread-1"}}


@pytest.fixture(autouse=True)
def refused(monkeypatch) -> list[tuple[str, str, str]]:
    """The order attempts the cancellation refused, by user, message and call."""
    seen: list[tuple[str, str, str]] = []

    async def refuse(user_id, message_id, tool_call_id):
        seen.append((user_id, message_id, tool_call_id))

    monkeypatch.setattr(
        "src.packs.finance.database.order_reconciliation.refuse_cut_off_proposal", refuse
    )
    monkeypatch.setattr(
        "src.packs.finance.database.trading_plans.refuse_proposed_plans", AsyncMock()
    )
    return seen


class _Model(GenericFakeChatModel):
    def bind_tools(self, tools, **kwargs):
        return self


@tool("manage_workspaces")
def _flash_workspaces(action: str) -> str:
    """Flash's confirmation-gated workspace tool."""
    return str(interrupt({"action_requests": [{"type": "create_workspace"}]}))


@tool("get_quote")
def _quote(symbol: str) -> str:
    """A tool both agents have."""
    return f"quote {symbol}"


@tool("ask_user")
def _ask(question: str) -> str:
    """A question the full agent resumes itself."""
    return str(interrupt({"question": question}))


@tool("manage_workspaces")
def _home_workspaces(action: str) -> str:
    """The Chief of Staff's workspace tool, under the name Flash's has."""
    return str(interrupt({"action_requests": [{"type": "create_workspace"}]}))


@tool("delegate_to_analyst")
def _delegate(question: str) -> str:
    """The Chief of Staff's hand-off, which Flash does not have."""
    return str(interrupt({"action_requests": [{"type": "delegate"}]}))


@tool("ptc_agent")
def _dispatch(question: str) -> str:
    """Flash's hand-off, which the Chief of Staff does not have."""
    return str(interrupt({"action_requests": [{"type": "dispatch"}]}))


_FLASH_TOOLS = [_flash_workspaces, _dispatch, _quote, _ask]
_HOME_TOOLS = [_home_workspaces, _delegate, _quote, _ask]


def _agent(saver, tools, *replies):
    return create_agent(
        _Model(messages=iter(replies)),
        tools=tools,
        checkpointer=saver,
        state_schema=DeltaAgentState,
    )


async def _flash_waiting_on(saver, *calls):
    flash = _agent(
        saver,
        [_flash_workspaces, _quote, _ask],
        AIMessage(content="", tool_calls=[{**c, "type": "tool_call"} for c in calls]),
    )
    await flash.ainvoke({"messages": [HumanMessage("go", id="h-1")]}, CONFIG)


@pytest.mark.asyncio
@pytest.mark.parametrize("next_input", ["message", "resume"])
async def test_a_flash_confirmation_is_cancelled_and_its_neighbour_kept(next_input):
    saver = InMemorySaver()
    await _flash_waiting_on(
        saver,
        {"name": "manage_workspaces", "args": {"action": "create"}, "id": "call-ws"},
        {"name": "get_quote", "args": {"symbol": "AAPL"}, "id": "call-q"},
    )
    full = _agent(saver, [_quote, _ask], AIMessage(content="answer", id="a-2"))

    cancelled = await cancel_tool_calls_it_lacks(full, "thread-1", user_id="user-1")

    # Only the cancellation is returned for the turn to stream: the neighbour's
    # result already streamed when its call returned.
    assert [(m.tool_call_id, m.status) for m in cancelled] == [("call-ws", "error")]
    assert cancelled[0].id
    state = await full.aget_state(CONFIG)
    assert not state.interrupts
    results = {
        m.tool_call_id: m.content
        for m in state.values["messages"]
        if isinstance(m, ToolMessage)
    }
    assert results["call-q"] == "quote AAPL"
    assert results["call-ws"].startswith("Not run")

    # Run twice it changes nothing: the second turn finds no waiting step.
    assert await cancel_tool_calls_it_lacks(full, "thread-1", user_id="user-1") == []
    turn = (
        {"messages": [HumanMessage("next", id="h-2")]}
        if next_input == "message"
        else Command(resume={"decisions": [{"type": "approve"}]})
    )
    out = await full.ainvoke(turn, CONFIG)
    assert out["messages"][-1].content == "answer"


@pytest.mark.asyncio
async def test_a_question_the_full_agent_can_resume_is_left_waiting():
    saver = InMemorySaver()
    await _flash_waiting_on(
        saver, {"name": "ask_user", "args": {"question": "Which?"}, "id": "call-ask"}
    )
    full = _agent(saver, [_quote, _ask])

    await cancel_tool_calls_it_lacks(full, "thread-1", user_id="user-1")

    assert (await full.aget_state(CONFIG)).interrupts



@pytest.mark.asyncio
@pytest.mark.parametrize("still_waits", [True, False])
async def test_a_question_a_report_sets_aside_tells_the_agent_to_ask_again(
    monkeypatch, still_waits
):
    """The agent the card belongs to could resume it; a report's turn answers
    it anyway, in words that say the user never replied, unless the user got
    to the card first."""
    monkeypatch.setattr(
        "src.server.database.runs.notification_parking.card_still_waits",
        AsyncMock(return_value=still_waits),
    )
    saver = InMemorySaver()
    await _flash_waiting_on(
        saver, {"name": "ask_user", "args": {"question": "Which?"}, "id": "call-ask"}
    )
    full = _agent(saver, [_quote, _ask], AIMessage(content="reported", id="a-2"))
    aside = dict(card_run_id="card-run", run_id="report-run", user_id="user-1")

    answers = await set_aside_card(full, "thread-1", **aside)

    if not still_waits:
        assert answers == []
        assert (await full.aget_state(CONFIG)).interrupts
        return
    assert [(m.tool_call_id, m.status) for m in answers] == [("call-ask", "error")]
    assert "10 minutes" in answers[0].content
    assert "Ask again if you still need it" in answers[0].content
    assert not (await full.aget_state(CONFIG)).interrupts
    # Nothing is left to set aside, and the report's message runs a model call.
    assert await set_aside_card(full, "thread-1", **aside) == []
    out = await full.ainvoke({"messages": [HumanMessage("report", id="h-2")]}, CONFIG)
    assert out["messages"][-1].content == "reported"


@pytest.mark.asyncio
async def test_a_set_aside_that_cannot_check_the_card_fails_the_turn(monkeypatch):
    """Swallowed, the report would run past a card it never set aside; the
    turn's error funnel takes it instead."""
    monkeypatch.setattr(
        "src.server.database.runs.notification_parking.card_still_waits",
        AsyncMock(side_effect=ConnectionError("db down")),
    )
    saver = InMemorySaver()
    await _flash_waiting_on(
        saver, {"name": "ask_user", "args": {"question": "Which?"}, "id": "call-ask"}
    )
    full = _agent(saver, [_quote, _ask])

    with pytest.raises(ConnectionError):
        await set_aside_card(
            full, "thread-1", card_run_id="card-run", run_id="report-run", user_id="user-1"
        )
    assert (await full.aget_state(CONFIG)).interrupts


@pytest.mark.asyncio
async def test_a_step_the_chief_of_staff_lacks_is_cancelled():
    """The approved call would otherwise reach an agent that has no such tool."""
    saver = InMemorySaver()
    waiting = _agent(
        saver,
        _FLASH_TOOLS,
        AIMessage(
            content="",
            tool_calls=[
                {
                    "name": "ptc_agent",
                    "args": {"question": "q"},
                    "id": "call-d",
                    "type": "tool_call",
                }
            ],
        ),
    )
    await waiting.ainvoke({"messages": [HumanMessage("go", id="h-1")]}, CONFIG)
    home = _agent(saver, _HOME_TOOLS, AIMessage(content="answer", id="a-2"))

    await cancel_tool_calls_it_lacks(home, "thread-1", user_id="user-1")

    state = await home.aget_state(CONFIG)
    assert not state.interrupts
    (result,) = [m for m in state.values["messages"] if isinstance(m, ToolMessage)]
    assert result.tool_call_id == "call-d"
    assert result.content.startswith("Not run")
    out = await home.ainvoke(
        Command(resume={"decisions": [{"type": "approve"}]}), CONFIG
    )
    assert out["messages"][-1].content == "answer"


@pytest.mark.asyncio
async def test_a_step_under_a_name_the_resuming_agent_has_is_left_waiting():
    """Matched by name, as the resume runs a call: both agents have a
    workspace tool, and the Chief of Staff resumes a pending one itself."""
    saver = InMemorySaver()
    await _flash_waiting_on(
        saver,
        {"name": "manage_workspaces", "args": {"action": "create"}, "id": "call-ws"},
    )
    home = _agent(saver, _HOME_TOOLS)

    await cancel_tool_calls_it_lacks(home, "thread-1", user_id="user-1")

    assert (await home.aget_state(CONFIG)).interrupts


@pytest.mark.asyncio
async def test_a_call_claude_code_holds_is_cancelled_for_a_turn_on_another_model():
    """Claude Code runs the call it waits on in a node only its graph has, so
    the other model's graph sees no step waiting and would drop the answer."""
    saver = InMemorySaver()
    claude = StateGraph(DeltaAgentState)
    claude.add_node("model", lambda s: {"messages": [AIMessage(
        content="", id="a-1", response_metadata={MESSAGE_ID_KEY: "msg_1"},
        tool_calls=[{"name": "ask_user", "args": {"question": "Which?"}, "id": "call-ask", "type": "tool_call"}],
    )]})
    claude.add_node("held", lambda s: {"messages": [ToolMessage(str(interrupt("ask")), tool_call_id="call-ask")]})
    claude.add_edge(START, "model")
    claude.add_edge("model", "held")
    claude.add_edge("held", END)
    await claude.compile(checkpointer=saver).ainvoke({"messages": [HumanMessage("go", id="h-1")]}, CONFIG)
    other = _agent(saver, [_quote, _ask], AIMessage(content="answer", id="a-2"))

    cancelled = await cancel_tool_calls_it_lacks(other, "thread-1", user_id="user-1", by_name=False)

    assert [(m.tool_call_id, m.status) for m in cancelled] == [("call-ask", "error")]
    out = await other.ainvoke(Command(resume={"decisions": [{"type": "approve"}]}), CONFIG)
    assert out["messages"][-1].content == "answer"
    assert await cancel_tool_calls_it_lacks(other, "thread-1", user_id="user-1", by_name=False) == []


@pytest.mark.pack("finance")  # an order attempt is finance's to refuse
@pytest.mark.asyncio
async def test_an_order_card_claude_code_holds_is_refused_when_a_turn_on_another_model_cancels_it(refused):
    """No answer reaches the card once its call is cancelled, so its attempt
    is refused rather than left proposed under a run that stays interrupted."""
    saver = InMemorySaver()
    claude = StateGraph(DeltaAgentState)
    claude.add_node("model", lambda s: {"messages": [AIMessage(
        content="", id="a-1", response_metadata={MESSAGE_ID_KEY: "msg_1"},
        tool_calls=[{"name": "place_order", "args": {"symbol": "AAPL"}, "id": "call-order", "type": "tool_call"}],
    )]})
    claude.add_node("order", lambda s: {"messages": [ToolMessage(str(interrupt("order")), tool_call_id="call-order")]})
    claude.add_edge(START, "model")
    claude.add_edge("model", "order")
    claude.add_edge("order", END)
    await claude.compile(checkpointer=saver).ainvoke({"messages": [HumanMessage("go", id="h-1")]}, CONFIG)
    other = _agent(saver, [_quote, _ask], AIMessage(content="answer", id="a-2"))

    cancelled = await cancel_tool_calls_it_lacks(other, "thread-1", user_id="user-1", by_name=False)

    assert [m.tool_call_id for m in cancelled] == ["call-order"]
    assert refused == [("user-1", "a-1", "call-order")]



def _claude_shaped(saver):
    """A graph wired as Claude Code's is (``build_claude_code_graph``): its
    opening nodes lead to ``model``, and ``model`` and ``tools`` route only by
    ``Command``, so a step answered as ``tools`` leaves nothing to run."""
    def model(state):
        return Command(update={"messages": [AIMessage("claude", id="c-1")]}, goto=END)

    def tools(state):
        return Command(goto="model")

    graph = StateGraph(DeltaAgentState)
    graph.add_node("resume", lambda s: {})
    graph.add_node("model", model, destinations=("tools", END))
    graph.add_node("tools", tools, destinations=("model",))
    graph.add_edge(START, "resume")
    graph.add_edge("resume", "model")
    return graph.compile(checkpointer=saver)


@pytest.mark.asyncio
async def test_a_question_another_model_left_waiting_opens_claude_codes_turn_afresh():
    """Answered as cancelled for Claude Code, the step leaves its graph no
    node to carry on in, so a resume would run nothing; a fresh input at the
    same checkpoint opens Claude's turn on that history."""
    saver = InMemorySaver()
    await _flash_waiting_on(saver, {"name": "ask_user", "args": {"question": "Which?"}, "id": "call-ask"})
    claude = _claude_shaped(saver)

    cancelled = await cancel_tool_calls_it_lacks(claude, "thread-1", user_id="user-1", by_name=False, claude_code=True)

    assert [m.tool_call_id for m in cancelled] == ["call-ask"]
    assert await opens_afresh(claude, "thread-1", None)
    out = await claude.ainvoke({"messages": []}, CONFIG)
    assert [m.content for m in out["messages"][-2:]] == [cancelled[0].content, "claude"]


@pytest.mark.asyncio
async def test_a_checkpoint_inside_another_models_turn_opens_claude_codes_turn_afresh():
    """A regenerate inside a resumed turn starts where the other model's
    graph runs a node Claude Code's lacks; a step Claude's graph has carries
    on as it is."""
    saver = InMemorySaver()
    other = StateGraph(DeltaAgentState)
    other.add_node("model", lambda s: {"messages": [AIMessage("r", id="a-1")]})
    other.add_node("Guard.before_model", lambda s: {})
    other.add_edge(START, "model")
    other.add_edge("model", "Guard.before_model")
    other.add_edge("Guard.before_model", END)
    other = other.compile(checkpointer=saver, interrupt_before=["model", "Guard.before_model"])
    await other.ainvoke({"messages": [HumanMessage("go", id="h-1")]}, CONFIG)
    at_model = (await other.aget_state(CONFIG)).config["configurable"]["checkpoint_id"]
    await other.ainvoke(None, CONFIG)
    inside = (await other.aget_state(CONFIG)).config["configurable"]["checkpoint_id"]
    claude = _claude_shaped(saver)

    assert await opens_afresh(claude, "thread-1", inside)
    assert not await opens_afresh(claude, "thread-1", at_model)


class _Card(AgentMiddleware):
    """A guard that puts a call to the user from its own node, as the order
    gate does, and is built only beside the tools it guards."""

    tools = [_quote]

    async def aafter_model(self, state, runtime):
        if state["messages"][-1].tool_calls:
            interrupt({"action_requests": [{"attempt_id": "a-1"}]})


async def _card_whose_guard_is_gone(saver):
    """A turn whose card waits on a guard the next turn's agent has not got,
    and that agent."""

    def build(reply, *middleware):
        return create_agent(
            _Model(messages=iter([reply])), tools=[_ask], middleware=middleware,
            checkpointer=saver, state_schema=DeltaAgentState,
        )

    call = {"name": "get_quote", "args": {"symbol": "F"}, "id": "call-o", "type": "tool_call"}
    asking = build(AIMessage(content="", id="a-1", tool_calls=[call]), _Card())
    await asking.ainvoke({"messages": [HumanMessage("go", id="h-1")]}, CONFIG)
    # With the guard still there, the card is the guard's to answer.
    assert await cancel_tool_calls_it_lacks(asking, "thread-1", user_id="user-1", by_name=False) == []
    return build(AIMessage(content="it was disconnected", id="a-2"))


@pytest.mark.asyncio
async def test_a_card_whose_guard_is_gone_is_answered_rather_than_run_past():
    """A brokerage disconnected while its order waits takes the gate with it,
    and LangGraph runs nothing on a resume of a node the graph lacks."""
    after = await _card_whose_guard_is_gone(InMemorySaver())

    [answer] = await cancel_tool_calls_it_lacks(after, "thread-1", user_id="user-1", by_name=False)
    out = await after.ainvoke(Command(resume={"order_decisions": {"a-1": {"type": "approve"}}}), CONFIG)

    assert (answer.tool_call_id, answer.status) == ("call-o", "error")
    assert "disconnected or turned off" in answer.content
    assert out["messages"][-1].content == "it was disconnected"


@pytest.mark.pack("finance")  # an order attempt is finance's to refuse
@pytest.mark.asyncio
async def test_an_order_whose_guard_is_gone_is_refused(refused):
    after = await _card_whose_guard_is_gone(InMemorySaver())
    await cancel_tool_calls_it_lacks(after, "thread-1", user_id="user-1", by_name=False)
    assert refused == [("user-1", "a-1", "call-o")]
