"""A turn nobody watches ends on the first tool call whose machine did not answer.

The tool hands the failure back as text, so without the stop the agent keeps
calling the model against a Mac that is asleep. The sandbox notes how its
calls ended, and the middleware raises from the connect failure once the tool
returns, which the run's failure funnel stamps as ``computer_unreachable``.
"""

from __future__ import annotations

import asyncio
import contextlib
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import ToolMessage
from langgraph.types import Command

from harness.agent.middleware import SubAgentMiddleware, ToolErrorHandlingMiddleware
from harness.agent.middleware.background_subagent.context import (
    current_background_tool_call_id,
)
from harness.agent.middleware.runtime_context import TurnContext
from harness.agent.middleware.tool.unreachable_stop import (
    BACK_NOTE,
    OFFLINE_NOTE,
    ComputerUnreachableError,
    ComputerUnreachableStopMiddleware,
)
from harness.config.agent import AgentConfig, LLMConfig
from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from harness.core.sandbox.retry import RetryPolicy
from harness.core.sandbox.runtime import (
    ExecResult,
    SandboxHostUnavailableError,
    SandboxRuntime,
)
from src.server.services.runs.stream_errors import unreachable_kind
from tests.unit.core.sandbox.fake_provider import fake_provider


def _sandbox():
    from harness.core.sandbox.sandbox import Sandbox

    config = CoreConfig(
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        security=SecurityConfig(),
        mcp=MCPConfig(),
        logging=LoggingConfig(),
        filesystem=FilesystemConfig(),
    )
    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=fake_provider("ssh"),
    ):
        sandbox = Sandbox(config=config)
    sandbox.runtime = AsyncMock(spec=SandboxRuntime)
    return sandbox


def _asleep() -> SandboxHostUnavailableError:
    """What a running computer's call raises once its reconnect finds the
    machine's tunnel down."""
    try:
        raise SSHConnectError("not_connected", "Work Mac is not connected.")
    except SSHConnectError as e:
        try:
            raise SandboxHostUnavailableError("sb-1", e.for_owner) from e
        except SandboxHostUnavailableError as wrapped:
            return wrapped


async def _call(sandbox, outcome) -> None:
    """One sandbox call, ending as ``outcome`` (an exception or a result)."""
    exec_ = AsyncMock(
        side_effect=outcome if isinstance(outcome, BaseException) else None,
        return_value=outcome,
    )
    await sandbox._runtime_call(
        exec_, "true", retry_policy=RetryPolicy.SAFE, allow_reconnect=False, retries=1
    )


def _request():
    call = {"name": "Bash", "args": {"command": "ls"}, "id": "call-1", "type": "tool_call"}
    return SimpleNamespace(tool_call=call, tool=None)


def _swallowing_tool(*calls):
    """A tool that, like Bash, turns each failed sandbox call into text."""

    async def handler(_request):
        for sandbox, outcome in calls:
            try:
                await _call(sandbox, outcome)
            except Exception as e:
                return ToolMessage(content=f"ERROR: {e}", tool_call_id="call-1")
        return ToolMessage(content="ok", tool_call_id="call-1")

    return handler


@pytest.mark.asyncio
async def test_a_call_whose_machine_did_not_answer_ends_the_turn():
    sandbox = _sandbox()
    middleware = ComputerUnreachableStopMiddleware(sandbox)

    with pytest.raises(ComputerUnreachableError) as raised:
        await middleware.awrap_tool_call(
            _request(), _swallowing_tool((sandbox, _asleep()))
        )

    # The run's funnel stamps it from the chain, as a turn failing at its start.
    assert unreachable_kind(raised.value) == {
        "error_kind": "computer_unreachable",
        "error_code": "not_connected",
    }
    assert str(raised.value) == "Work Mac is not connected."


@pytest.mark.asyncio
async def test_the_stop_names_the_computer_that_did_not_answer():
    """Its error frame names that computer, so the card says which machine
    to wake rather than the one the thread's page shows."""
    from harness.core.sandbox.providers.ssh_errors import unreachable_computer_id

    sandbox = _sandbox()
    middleware = ComputerUnreachableStopMiddleware(sandbox, computer_id="c-mac")

    with pytest.raises(ComputerUnreachableError) as raised:
        await middleware.awrap_tool_call(
            _request(), _swallowing_tool((sandbox, _asleep()))
        )

    try:
        raise RuntimeError("the run failed") from raised.value
    except RuntimeError as wrapped:
        assert unreachable_computer_id(wrapped) == "c-mac"


@pytest.mark.asyncio
async def test_a_blip_the_call_rode_out_does_not():
    sandbox = _sandbox()
    middleware = ComputerUnreachableStopMiddleware(sandbox)

    async def handler(_request):
        with pytest.raises(SandboxHostUnavailableError):
            await _call(sandbox, _asleep())
        await _call(sandbox, ExecResult("", "", 0))
        return ToolMessage(content="ok", tool_call_id="call-1")

    result = await middleware.awrap_tool_call(_request(), handler)
    assert result.content == "ok"


@pytest.mark.asyncio
async def test_another_computer_asleep_leaves_the_turn_to_the_agent():
    """A Chief of Staff call reaching another of the user's computers fails on
    its own; the turn can still work on its own computer."""
    own, other = _sandbox(), _sandbox()
    middleware = ComputerUnreachableStopMiddleware(own)

    result = await middleware.awrap_tool_call(
        _request(), _swallowing_tool((other, _asleep()))
    )
    assert result.content.startswith("ERROR:")


@pytest.mark.asyncio
async def test_a_machine_that_answered_and_refused_leaves_it_to_the_agent():
    sandbox = _sandbox()
    middleware = ComputerUnreachableStopMiddleware(sandbox)
    refused = SSHConnectError("auth_failed", "Work Mac refused the key.")

    result = await middleware.awrap_tool_call(
        _request(), _swallowing_tool((sandbox, refused))
    )
    assert result.content.startswith("ERROR:")


# ─── Where the stop sits ──────────────────────────────────────────────


def _stacks(turn_context) -> tuple[list, list]:
    """The main agent's middleware and the one every subagent is built on."""
    from harness.agent.agent import AgentBuilder

    config = AgentConfig(
        llm=LLMConfig(name="test-model"),
        security=SecurityConfig(),
        logging=LoggingConfig(),
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        mcp=MCPConfig(),
        filesystem=FilesystemConfig(),
    )
    llm = GenericFakeChatModel(messages=iter([]))
    main: list[list] = []
    handed: list[list] = []
    real = SubAgentMiddleware

    def build(_model, **built):
        main.append(list(built["middleware"]))
        graph = MagicMock()
        graph.with_config.return_value = graph
        return graph

    def spy(*args, **kwargs):
        handed.append(list(kwargs["default_middleware"]))
        return real(*args, **kwargs)

    with (
        patch.object(AgentConfig, "get_llm_client", return_value=llm),
        patch("harness.agent.middleware.compaction.compact.create_llm", return_value=llm),
        patch("harness.agent.agent.create_agent", side_effect=build),
        patch("harness.agent.subagents.assembly.SubAgentMiddleware", side_effect=spy),
    ):
        AgentBuilder(config).build(
            llm=llm,
            thread_id="t-1",
            sandbox=MagicMock(),
            mcp_registry=MagicMock(),
            turn_context=turn_context,
        )
    return main[0], handed[0]


def test_a_turn_nobody_watches_stops_outside_the_error_handler():
    """Inside it, the stop would come back to the model as one more result."""
    for stack in _stacks(TurnContext(unwatched=True)):
        kinds = [type(m) for m in stack]
        assert kinds.index(ComputerUnreachableStopMiddleware) < kinds.index(
            ToolErrorHandlingMiddleware
        )


def test_a_turn_someone_sent_only_adds_the_note():
    for stack in _stacks(TurnContext()):
        mounted = [m for m in stack if isinstance(m, ComputerUnreachableStopMiddleware)]
        assert len(mounted) == 1 and mounted[0]._stop is False
    for stack in _stacks(TurnContext(unwatched=True)):
        mounted = [m for m in stack if isinstance(m, ComputerUnreachableStopMiddleware)]
        assert len(mounted) == 1 and mounted[0]._stop is True


# ─── The offline note on a watched turn ───────────────────────────────


@pytest.mark.asyncio
async def test_a_watched_turn_gets_the_offline_note_after_the_error():
    sandbox = _sandbox()
    middleware = ComputerUnreachableStopMiddleware(sandbox, stop=False)

    result = await middleware.awrap_tool_call(
        _request(), _swallowing_tool((sandbox, _asleep()))
    )

    assert result.content.startswith("ERROR: Work Mac is not connected.")
    assert result.content.endswith(OFFLINE_NOTE)
    assert result.content.count(OFFLINE_NOTE) == 1


@pytest.mark.asyncio
async def test_the_note_is_not_added_twice():
    sandbox = _sandbox()
    middleware = ComputerUnreachableStopMiddleware(sandbox, stop=False)

    async def handler(request):
        first = await _swallowing_tool((sandbox, _asleep()))(request)
        return ToolMessage(content=first.content + "\n\n" + OFFLINE_NOTE, tool_call_id="call-1")

    result = await middleware.awrap_tool_call(_request(), handler)
    assert result.content.count(OFFLINE_NOTE) == 1


@pytest.mark.asyncio
async def test_the_note_reaches_a_result_the_skill_loader_wrapped():
    """A failed Read of a SKILL.md comes back inside the skill loader's
    Command; the note goes on that call's message, and the rest of the
    update is kept."""
    sandbox = _sandbox()
    middleware = ComputerUnreachableStopMiddleware(sandbox, stop=False)

    async def handler(request):
        failed = await _swallowing_tool((sandbox, _asleep()))(request)
        return Command(update={"loaded_skills": ["dcf"], "messages": [failed]})

    result = await middleware.awrap_tool_call(_request(), handler)

    assert isinstance(result, Command)
    assert result.update["loaded_skills"] == ["dcf"]
    (message,) = result.update["messages"]
    assert message.content.endswith(OFFLINE_NOTE)


@pytest.mark.asyncio
async def test_an_unrelated_error_gets_no_note():
    sandbox = _sandbox()
    middleware = ComputerUnreachableStopMiddleware(sandbox, stop=False)
    refused = SSHConnectError("auth_failed", "Work Mac refused the key.")

    for outcome in (refused, RuntimeError("boom")):
        result = await middleware.awrap_tool_call(
            _request(), _swallowing_tool((sandbox, outcome))
        )
        assert OFFLINE_NOTE not in result.content


# ─── A turn that waits for its machine ────────────────────────────────


def _gateway_down() -> SandboxHostUnavailableError:
    """What a call raises while the tunnel gateway itself is not answering."""
    failure = SandboxHostUnavailableError("sb-1", "The tunnel is not answering.")
    failure.__cause__ = SSHConnectError("gateway_unreachable", "The tunnel is not answering.")
    return failure


def _watch(*, back: bool = False, pauses: bool = True):
    return SimpleNamespace(
        pauses=lambda _failure: pauses,
        back=AsyncMock(return_value=back),
        pause=AsyncMock(return_value=False),
    )


async def _drop(sandbox, failure, **mounted):
    middleware = ComputerUnreachableStopMiddleware(sandbox, computer_id="c-mac", stop=False, **mounted)
    return await middleware.awrap_tool_call(_request(), _swallowing_tool((sandbox, failure)))


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [_asleep, _gateway_down])
async def test_a_turn_whose_machine_stays_away_pauses(failure):
    """The gateway's own restart takes every machine away with it."""
    with pytest.raises(ComputerUnreachableError) as raised:
        await _drop(_sandbox(), failure(), watch=_watch())
    assert raised.value.resumes_with_computer is True


@pytest.mark.asyncio
async def test_a_machine_that_came_back_leaves_the_call_to_the_agent_to_check():
    result = await _drop(_sandbox(), _asleep(), watch=_watch(back=True))
    assert result.content.startswith("ERROR:") and result.content.endswith(BACK_NOTE)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("watched", "told"),
    [
        ({"back": True}, ["waiting", "over"]),
        ({"pauses": False}, ["waiting", "over"]),
        # It pauses, so it waits still: "over" would take the page's notice away.
        ({}, ["waiting"]),
    ],
)
async def test_the_wait_is_told_over_only_where_the_turn_goes_on(watched, told):
    signals: list[str] = []
    with patch(
        "harness.agent.middleware.tool.unreachable_stop.get_stream_writer",
        return_value=lambda event: signals.append(event["signal"]),
    ), contextlib.suppress(ComputerUnreachableError):
        await _drop(_sandbox(), _asleep(), watch=_watch(**watched))
    assert signals == told


@pytest.mark.asyncio
async def test_a_machine_back_in_vain_is_taken_as_away():
    """It reads as back and answers no call, which would go on for ever."""
    sandbox, watch = _sandbox(), _watch(back=True)
    middleware = ComputerUnreachableStopMiddleware(sandbox, stop=False, watch=watch)
    failing = _swallowing_tool((sandbox, _asleep()))
    for _ in range(2):
        await middleware.awrap_tool_call(_request(), failing)
    with pytest.raises(ComputerUnreachableError):
        await middleware.awrap_tool_call(_request(), failing)
    assert watch.back.await_count == 2


@pytest.mark.asyncio
async def test_the_calls_of_one_drop_count_as_one_whenever_each_fails():
    sandbox, watch = _sandbox(), _watch(back=True)
    middleware = ComputerUnreachableStopMiddleware(sandbox, stop=False, watch=watch)
    failing = _swallowing_tool((sandbox, _asleep()))
    ends = [asyncio.Event() for _ in range(4)]

    async def call(end):
        async def tool(request):
            await end.wait()
            return await failing(request)

        return await middleware.awrap_tool_call(_request(), tool)

    calls = [asyncio.create_task(call(end)) for end in ends]
    await asyncio.sleep(0)
    for end, under_way in zip(ends, calls):
        end.set()
        assert (await under_way).content.endswith(BACK_NOTE)


@pytest.mark.asyncio
async def test_a_subagent_pauses_its_whole_turn():
    """A raise of its own would end the subagent alone, as a failure its
    parent reads."""
    sandbox, watch = _sandbox(), _watch()
    failure = _asleep()
    token = current_background_tool_call_id.set("task-1")
    try:
        await _drop(sandbox, failure, watch=watch)
    finally:
        current_background_tool_call_id.reset(token)
    watch.pause.assert_awaited_once_with(failure)


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", [True, False])
async def test_the_gateway_down_is_not_blamed_on_a_turn_that_cannot_pause(stop):
    sandbox = _sandbox()
    middleware = ComputerUnreachableStopMiddleware(
        sandbox, stop=stop, watch=_watch(pauses=False)
    )
    result = await middleware.awrap_tool_call(
        _request(), _swallowing_tool((sandbox, _gateway_down()))
    )
    assert result.content.startswith("ERROR:") and OFFLINE_NOTE not in result.content
