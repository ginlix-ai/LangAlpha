"""Where a build wires the reach its host gives it.

The host decides who reaches which computers: the Chief of Staff the user's
others, and a bot seated on shared workspaces, in either role, their
computers. The build wraps the main agent's machine tools whenever it is
given a reach, never a subagent's; CopyFile and a send's files come only with
the user's own computers, whose words they speak; and on a computer whose
commands stay in the call (``ComputerTarget.background``) a command never
moves to the background, nor is its wait cut short to move it there.
"""

from __future__ import annotations

import contextlib
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel

from harness.agent import agent as agent_module
from harness.agent.agent import AgentBuilder
from harness.agent.tools.computer_reach import ComputerTarget
from harness.config.agent import AgentConfig, LLMConfig
from harness.config.core import (
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)
from harness.core.project_context import ProjectContext

OWNER = "a0000000-0000-4000-8000-000000000001"
WORKSPACE = "00000000-0000-4000-8000-00000000aaaa"
THREAD = "00000000-0000-4000-8000-00000000bbbb"


def _target(*, background: bool) -> ComputerTarget:
    return ComputerTarget(
        computer_id="00000000-0000-4000-8000-00000000cccc",
        name="Semis",
        session=SimpleNamespace(sandbox=MagicMock(), computer_id="c"),
        project=ProjectContext(workspace_id="", dir_name=None),
        root="/home/daytona",
        background=background,
    )


class _Reach:
    field = "The name of a shared workspace's computer to run on."

    def __init__(self, *, user_computers: bool, background: bool = False) -> None:
        self.user_computers = user_computers
        self._target = _target(background=background)

    async def reach(self, computer: str):
        return self._target

    async def target(self, computer):
        return self._target

    async def in_use(self, target) -> None:
        pass

    async def elsewhere(self):
        return ()


def _build(reach, role: str = "analyst") -> dict:
    config = AgentConfig(
        llm=LLMConfig(name="test-model"),
        security=SecurityConfig(),
        logging=LoggingConfig(),
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        mcp=MCPConfig(),
        filesystem=FilesystemConfig(),
    )
    llm = GenericFakeChatModel(messages=iter([]))
    built: dict = {"agents": []}

    def fake_create_agent(_model, **kwargs):
        built["agents"].append(kwargs)
        graph = MagicMock()
        graph.with_config.return_value = graph
        return graph

    spies = {
        "bash": MagicMock(wraps=agent_module.create_execute_bash_tool),
        "tasks": MagicMock(wraps=agent_module.task_middleware),
    }
    sandbox = MagicMock(computer_root="/home/workspace", mounts_livefs=True)
    sandbox.workspace.return_value.workspace = "/home/workspace/Desk"
    with (
        patch.object(AgentConfig, "get_llm_client", return_value=llm),
        patch("harness.agent.middleware.compaction.compact.create_llm", return_value=llm),
        patch("harness.agent.agent.create_agent", side_effect=fake_create_agent),
        patch("harness.agent.agent.create_execute_bash_tool", spies["bash"]),
        patch("harness.agent.agent.task_middleware", spies["tasks"]),
        # A host that keeps commands, so the main agent's calls hand off.
        patch("harness.agent.agent.host", return_value=SimpleNamespace(commands=object())),
    ):
        AgentBuilder(config).build(
            sandbox=sandbox,
            mcp_registry=MagicMock(),
            llm=llm,
            thread_id=THREAD,
            project=ProjectContext(WORKSPACE, "Desk"),
            user_id=OWNER,
            owner_id=OWNER,
            role=role,
            computers=reach,
            store=MagicMock(),
        )
    main = next(a for a in built["agents"] if a.get("state_schema") is not None)
    return {"main": main, **spies}


def _tools(built: dict) -> dict:
    return {t.name: t for t in built["main"]["tools"]}


@pytest.mark.parametrize("role", ["analyst", "chief_of_staff"])
def test_a_reach_of_shared_computers_wraps_the_main_agents_tools_in_either_role(role):
    built = _build(_Reach(user_computers=False), role)
    tools = _tools(built)
    for name in ("Bash", "ExecuteCode", "Read", "Write", "Edit", "Glob", "Grep"):
        props = tools[name].tool_call_schema.model_json_schema()["properties"]
        assert props["computer"]["description"] == _Reach.field
    # Its words name the user's computers alone.
    assert "CopyFile" not in tools
    # A subagent's tools stay on this computer.
    for tool in built["tasks"].call_args.kwargs["tools"]:
        if tool.name in ("Bash", "Read"):
            assert "computer" not in tool.args


def test_a_reach_of_the_users_computers_brings_copyfile():
    tools = _tools(_build(_Reach(user_computers=True), "chief_of_staff"))
    assert "CopyFile" in tools


def test_no_reach_leaves_every_tool_here():
    tools = _tools(_build(None))
    assert "computer" not in tools["Bash"].args
    assert "CopyFile" not in tools


async def _bash_there(built: dict) -> dict:
    """The arguments the Bash a call on the reached computer runs was built with."""
    before = built["bash"].call_count
    with (
        # Built at the computer's first call, by the name the build module holds.
        patch("harness.agent.agent.create_execute_bash_tool", built["bash"]),
        contextlib.suppress(Exception),
    ):
        await _tools(built)["Bash"].ainvoke(
            {"type": "tool_call", "name": "Bash", "id": "c1", "args": {"command": "ls", "computer": "Semis"}},
            {"configurable": {"thread_id": THREAD}},
        )
    assert built["bash"].call_count == before + 1
    return built["bash"].call_args.kwargs


@pytest.mark.asyncio
async def test_a_command_on_a_computer_whose_commands_stay_in_the_call_never_hands_off():
    built = _build(_Reach(user_computers=False, background=False))
    kw = await _bash_there(built)
    assert kw["hand_off"].computer == "Semis"
    assert kw["hand_off"].background is False
    # Nothing arriving cuts its wait short to move it to the background.
    assert kw["wake"] is None


@pytest.mark.asyncio
async def test_a_command_on_another_of_the_users_computers_still_hands_off():
    built = _build(_Reach(user_computers=True, background=True), "chief_of_staff")
    kw = await _bash_there(built)
    assert kw["hand_off"].background is True
    assert kw["wake"] is not None
