"""What the approval and order hooks see on a langalpha turn.

Both read the newest assistant message and the results after it, which a
Claude Code turn needs: it runs them once the rest of a batch is answered. On a
langalpha turn they run right after the model, and every after-model hook that
runs ahead of them writes no message, so the newest message there is the
model's own and no result follows it: reading it that way changes nothing.
"""

from unittest.mock import MagicMock, patch

import pytest
from langchain.agents.middleware import AgentMiddleware
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.tools import StructuredTool

from harness.agent.middleware.direct_mcp import METADATA_KEY
from src.packs.finance.order_governance import OrderGovernanceMiddleware
from src.packs.finance.trading_plan_gate import TradingPlanGate
from harness.agent.middleware.plan_close_out import PlanCloseOutMiddleware
from harness.agent.middleware.runtime_context.frozen_prompt import SystemPinMiddleware
from harness.config.agent import AgentConfig, LLMConfig
from harness.config.core import DaytonaConfig, FilesystemConfig, LoggingConfig, MCPConfig, SandboxConfig, SecurityConfig
from src.tools.secretary.approvals import StandingApprovalMiddleware


def _main_stack() -> list:
    from harness.agent.agent import AgentBuilder

    config = AgentConfig(
        llm=LLMConfig(name="test-model"), security=SecurityConfig(), logging=LoggingConfig(),
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")), mcp=MCPConfig(), filesystem=FilesystemConfig(),
    )
    order = StructuredTool.from_function(func=lambda symbol: "placed", name="mcp__broker__place_order", description="t")
    order.metadata = {METADATA_KEY: {"server": "broker", "tool": "place_order", "approval": True,
                                     "order": {"action": "place", "mode": "paper"}}}
    llm = GenericFakeChatModel(messages=iter([]))
    built: list[list] = []

    def capture(_model, **kwargs):
        built.append(list(kwargs["middleware"]))
        graph = MagicMock()
        graph.with_config.return_value = graph
        return graph

    with (
        patch.object(AgentConfig, "get_llm_client", return_value=llm),
        patch("harness.agent.middleware.compaction.compact.create_llm", return_value=llm),
        patch("harness.agent.agent.create_agent", side_effect=capture),
    ):
        AgentBuilder(config).build(
            llm=llm, thread_id="t-1", user_id="u-1", sandbox=MagicMock(), mcp_registry=MagicMock(),
            role="chief_of_staff", direct_mcp=MagicMock(tools=[order]), part_inputs={"finance": MagicMock(ids={"user_id": "u-1", "workspace_id": "w-1", "thread_id": "t-1", "run_id": "r-1"})},
        )
    return built[0]


def _after_model_order(stack: list) -> list[type]:
    """The after-model hooks in the order a turn runs them: innermost first."""
    hooks = [m for m in stack if type(m).aafter_model is not AgentMiddleware.aafter_model
             or type(m).after_model is not AgentMiddleware.after_model]
    return [type(m) for m in reversed(hooks)]


def test_the_approval_hook_runs_ahead_of_any_after_model_hook_that_writes_a_message():
    order = _after_model_order(_main_stack())
    assert StandingApprovalMiddleware in order
    assert set(order[: order.index(StandingApprovalMiddleware)]) <= {SystemPinMiddleware}


@pytest.mark.pack("finance")  # the order hook is finance's
def test_the_order_hook_runs_ahead_of_any_after_model_hook_that_writes_a_message():
    order = _after_model_order(_main_stack())
    assert OrderGovernanceMiddleware in order
    ahead = order[: order.index(OrderGovernanceMiddleware)]
    # The plan gate writes only the answer of a proposal it was called with, and
    # orders sent beside one are judged once it is answered.
    assert set(ahead) <= {StandingApprovalMiddleware, SystemPinMiddleware, TradingPlanGate}


def test_the_plan_close_out_runs_last_so_its_jump_back_to_the_model_skips_no_hook():
    order = _after_model_order(_main_stack())
    assert order[-1] is PlanCloseOutMiddleware
