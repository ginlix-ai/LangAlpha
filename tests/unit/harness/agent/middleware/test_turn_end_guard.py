"""``TurnEndGuardMiddleware`` ends the run after a step whose results end the
turn (an accepted quiet, a bot's final message) and only then."""

import pytest
from langchain.agents import create_agent
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from harness.agent.middleware.ask_user import AskUserMiddleware
from harness.agent.middleware.turn_end import TurnEndGuardMiddleware
from harness.agent.wire import ENDS_TURN, REJECTED_WITHOUT_FEEDBACK, USER_REPLIED

END = {"jump_to": "end"}


def call(name: str, call_id: str) -> dict:
    return {"name": name, "args": {}, "id": call_id}


def result(name: str, call_id: str, **artifact) -> ToolMessage:
    return ToolMessage(
        content="ok", name=name, tool_call_id=call_id, artifact=artifact or None
    )


WAKE = HumanMessage(content="<wakeup>\nIt is 08:30 EDT.\n</wakeup>")
QUIET_CALL = AIMessage(content="", tool_calls=[call("schedule_wakeup", "q1")])
QUIET_OK = result("schedule_wakeup", "q1", quiet=True, changed=False, **{ENDS_TURN: True})


async def decide(messages):
    return await TurnEndGuardMiddleware().abefore_model({"messages": messages})


@pytest.mark.asyncio
async def test_a_round_that_ended_quietly_ends_the_run():
    assert await decide([WAKE, QUIET_CALL, QUIET_OK]) == END


@pytest.mark.asyncio
async def test_the_sync_hook_decides_the_same_way():
    assert (
        TurnEndGuardMiddleware().before_model(
            {"messages": [WAKE, QUIET_CALL, QUIET_OK]}
        )
        == END
    )
    assert TurnEndGuardMiddleware().before_model({"messages": [WAKE]}) is None


@pytest.mark.asyncio
async def test_a_quiet_mark_alone_does_not_end_it():
    """The tool says a result ends the turn; the guard reads nothing else."""
    marked = result("schedule_wakeup", "q1", quiet=True, changed=False)
    assert await decide([WAKE, QUIET_CALL, marked]) is None


@pytest.mark.asyncio
async def test_a_refused_quiet_lets_the_run_go_on():
    refused = result("schedule_wakeup", "q1", quiet=False, changed=False)
    assert await decide([WAKE, QUIET_CALL, refused]) is None


@pytest.mark.asyncio
async def test_other_calls_of_the_round_still_ran_and_do_not_stop_it_ending():
    two = AIMessage(
        content="", tool_calls=[call("web_search", "s1"), call("schedule_wakeup", "q1")]
    )
    assert await decide([WAKE, two, result("web_search", "s1"), QUIET_OK]) == END


@pytest.mark.asyncio
async def test_a_quiet_in_an_earlier_round_does_not_end_a_later_one():
    later = AIMessage(content="", tool_calls=[call("web_search", "s1")])
    assert (
        await decide([WAKE, QUIET_CALL, QUIET_OK, later, result("web_search", "s1")])
        is None
    )


@pytest.mark.asyncio
async def test_something_new_after_the_results_is_answered_first():
    steered = HumanMessage(
        content="Also check AMD.",
        additional_kwargs={"lc_source": "steering", "steering_delivered": {"count": 1}},
    )
    assert await decide([WAKE, QUIET_CALL, QUIET_OK, steered]) is None


@pytest.mark.asyncio
async def test_an_ordinary_tool_result_does_not_end_the_run():
    assert (
        await decide(
            [
                WAKE,
                AIMessage(content="", tool_calls=[call("web_search", "s1")]),
                result("web_search", "s1"),
            ]
        )
        is None
    )


ASK = HumanMessage(content="is NVDA on nasdaq?")


def sent(call_id: str, **artifact) -> ToolMessage:
    return ToolMessage(
        content="status: sent\nto: this conversation",
        name="send_message",
        tool_call_id=call_id,
        artifact={"type": "conversation_message", **artifact},
    )


@pytest.mark.asyncio
async def test_a_final_message_ends_the_run_with_the_other_calls_of_its_step():
    step = AIMessage(
        content="", tool_calls=[call("send_message", "m1"), call("Write", "w1")]
    )
    assert await decide([ASK, step, sent("m1", **{ENDS_TURN: True}), result("Write", "w1")]) == END


@pytest.mark.asyncio
async def test_a_message_that_is_not_final_lets_the_run_go_on():
    step = AIMessage(content="", tool_calls=[call("send_message", "m1")])
    assert await decide([ASK, step, sent("m1")]) is None


FINAL = sent("m1", **{ENDS_TURN: True})


@pytest.mark.asyncio
async def test_the_users_reply_in_the_final_step_is_answered():
    """An answer, a declined hand-off or a rejected order, beside the message."""
    step = AIMessage(
        content="", tool_calls=[call("send_message", "m1"), call("delegate_to_analyst", "d1")]
    )
    declined = ToolMessage(
        content='User declined the hand-off, saying: "do it here".',
        tool_call_id="d1",
        artifact={USER_REPLIED: True},
    )
    assert await decide([ASK, step, FINAL, declined]) is None


@pytest.mark.asyncio
async def test_a_result_is_the_users_reply_by_its_mark_not_its_words():
    step = AIMessage(content="", tool_calls=[call("send_message", "m1"), call("Write", "w1")])
    worded = ToolMessage(
        content=REJECTED_WITHOUT_FEEDBACK, name="Write", tool_call_id="w1", status="error"
    )
    assert await decide([ASK, step, FINAL, worded]) == END


@pytest.mark.asyncio
async def test_a_question_beside_a_final_message_gets_its_answer_read_through_create_agent():
    """The question pauses the step after the message went; once answered,
    the model is asked again, and with no question the step ends the run."""

    @tool("send_message", response_format="content_and_artifact")
    def send_message(text: str) -> tuple[str, dict]:
        """Post a message to the user."""
        return "status: sent\nto: this conversation", {"type": "conversation_message", ENDS_TURN: True}

    class Asks(BaseChatModel):
        calls: int = 0
        ask: bool = True

        @property
        def _llm_type(self):
            return "asks"

        def bind_tools(self, tools, **kwargs):
            return self

        def _generate(self, *args, **kwargs):
            raise NotImplementedError

        async def _agenerate(self, messages, **kwargs):
            self.calls += 1
            if self.calls > 1:
                return ChatResult(generations=[ChatGeneration(message=AIMessage(content="Noted."))])
            calls = [{"name": "send_message", "args": {"text": "NVDA is up."}, "id": "m1", "type": "tool_call"}]
            if self.ask:
                calls.append(
                    {
                        "name": "AskUserQuestion",
                        "args": {"question": "AMD too?", "options": ["yes", "no"]},
                        "id": "a1",
                        "type": "tool_call",
                    }
                )
            return ChatResult(generations=[ChatGeneration(message=AIMessage(content="", tool_calls=calls))])

    async def run(model: Asks, thread: str):
        agent = create_agent(
            model,
            tools=[send_message],
            middleware=[TurnEndGuardMiddleware(), AskUserMiddleware()],
            checkpointer=InMemorySaver(),
        )
        config = {"configurable": {"thread_id": thread}}
        state = await agent.ainvoke({"messages": [ASK]}, config)
        if (await agent.aget_state(config)).next:
            resume = {"decisions": [{"type": "approve", "message": "yes"}]}
            state = await agent.ainvoke(Command(resume=resume), config)
        return state["messages"]

    asked = Asks()
    messages = await run(asked, "asked")
    assert asked.calls == 2 and messages[-1].content == "Noted."
    assert "User answered: yes" in [m.content for m in messages if isinstance(m, ToolMessage)]

    told = Asks(ask=False)
    messages = await run(told, "told")
    assert told.calls == 1 and isinstance(messages[-1], ToolMessage)
