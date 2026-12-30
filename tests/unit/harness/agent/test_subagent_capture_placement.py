"""Where the two subagent capture middleware sit in the stack every subagent
is built on.

The result capture has to see the message the subagent's checkpoint is
written with, since replay projects from that checkpoint: outermost of the
tool wrappers, so it also streams the time-up stop's refusal, with nothing
between it and eviction that changes a result. The tool-call capture and
metrics stay innermost.
"""

from unittest.mock import MagicMock, patch

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel

from harness.agent.middleware import (
    LargeResultEvictionMiddleware,
    SubAgentMiddleware,
)
from harness.agent.middleware.background_subagent import (
    SubagentEventCaptureMiddleware,
    SubagentToolResultCaptureMiddleware,
)
from harness.agent.middleware.runtime_context import TimeUpToolStopMiddleware
from harness.agent.middleware.tool import UnfinishedCallMiddleware
from harness.config.agent import AgentConfig
from tests.unit.harness.agent.test_time_up_stop_placement import (
    _config,
    _fake_graph,
    _wraps_tools,
)


@pytest.fixture(scope="module")
def subagent_stack() -> list:
    from harness.agent.agent import AgentBuilder

    llm = GenericFakeChatModel(messages=iter([]))
    handed: list[list] = []
    real = SubAgentMiddleware

    def spy(*args, **kwargs):
        handed.append(list(kwargs["default_middleware"]))
        return real(*args, **kwargs)

    with (
        patch.object(AgentConfig, "get_llm_client", return_value=llm),
        patch(
            "harness.agent.middleware.compaction.compact.create_llm",
            return_value=llm,
        ),
        patch("harness.agent.agent.create_agent", side_effect=_fake_graph([])),
        patch("harness.agent.subagents.assembly.SubAgentMiddleware", side_effect=spy),
    ):
        AgentBuilder(_config()).build(
            llm=llm, thread_id="t-1", sandbox=MagicMock(), mcp_registry=MagicMock()
        )
    return handed[0]


def test_results_are_captured_outside_the_time_up_stop_and_eviction(subagent_stack):
    wrappers = [type(m) for m in subagent_stack if _wraps_tools(m)]
    assert wrappers[:4] == [
        SubagentToolResultCaptureMiddleware,
        TimeUpToolStopMiddleware,
        UnfinishedCallMiddleware,
        LargeResultEvictionMiddleware,
    ]
    assert wrappers.count(SubagentToolResultCaptureMiddleware) == 1


def test_tool_calls_and_metrics_are_captured_innermost(subagent_stack):
    assert isinstance(subagent_stack[-1], SubagentEventCaptureMiddleware)
    assert sum(isinstance(m, SubagentEventCaptureMiddleware) for m in subagent_stack) == 1
