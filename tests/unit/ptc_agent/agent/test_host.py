"""The agent's host: one value installed where the process starts, refused
whole when a service lacks what its protocol names, and absent services read
as an agent with no application behind it."""

from unittest.mock import MagicMock, patch

import pytest
from langchain_core.language_models.fake_chat_models import FakeListChatModel
from langchain_core.tools import StructuredTool

from ptc_agent.agent.host import Host, host
from ptc_agent.agent.middleware.provenance.command_trace import (
    CommandTrace,
    read_command_trace,
)
from src.server.agent_runtime.host import HOST


class _NoSweep:
    """A ledger that forgot ``spared_by_idle_sweep``."""

    async def record_handoff(self, **row):
        return None

    async def command(self, thread_id, command_id, *, with_trace=False):
        return None


def test_a_host_whose_service_lacks_a_method_is_refused_and_the_last_stays(hosting):
    before = host()

    with pytest.raises(TypeError, match="CommandLedger"):
        hosting(Host(commands=_NoSweep()))

    assert host() is before


def _main_tools() -> dict[str, StructuredTool]:
    """The main agent's Bash and ExecuteCode in a workspace's thread."""
    from ptc_agent.agent.agent import PTCAgent
    from ptc_agent.config.agent import AgentConfig, LLMConfig
    from ptc_agent.config.core import (
        DaytonaConfig, FilesystemConfig, LoggingConfig, MCPConfig, SandboxConfig, SecurityConfig,
    )
    from ptc_agent.core.project_context import ProjectContext

    config = AgentConfig(
        llm=LLMConfig(name="claude-haiku-5-5"), security=SecurityConfig(), logging=LoggingConfig(),
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")), mcp=MCPConfig(),
        filesystem=FilesystemConfig(),
    )
    model = FakeListChatModel(responses=["x"])
    made: dict[str, StructuredTool] = {}
    build = StructuredTool.from_function.__func__

    def recorded(cls, *args, **kwargs):
        tool = build(cls, *args, **kwargs)
        made.setdefault(tool.name, tool)
        return tool

    with (
        patch.object(AgentConfig, "get_llm_client", return_value=model),
        patch("ptc_agent.agent.middleware.compaction.compact.create_llm", return_value=model),
        patch.object(StructuredTool, "from_function", classmethod(recorded)),
    ):
        PTCAgent(config).create_agent(
            llm=model, thread_id="t-1", user_id="u-1", mcp_registry=MagicMock(),
            sandbox=MagicMock(), project=ProjectContext(workspace_id="w-1", dir_name="alpha"),
        )
    return {name: made[name] for name in ("Bash", "ExecuteCode")}


@pytest.mark.parametrize(("lent", "hands_off"), [(HOST, True), (Host(), False)])
def test_a_command_is_handed_off_only_where_a_ledger_records_it(hosting, lent, hands_off):
    """With no ledger the main agent's command is waited on to its end, as a
    subagent's is, so its tools offer no background."""
    hosting(lent)

    tools = _main_tools()

    assert ("run_in_background" in tools["Bash"].args) is hands_off
    assert ("moves to the background" in tools["ExecuteCode"].description) is hands_off


@pytest.mark.asyncio
async def test_with_no_ledger_a_command_brings_no_trace(hosting):
    hosting(Host())

    assert await read_command_trace("t-1", "c-1") == CommandTrace()
