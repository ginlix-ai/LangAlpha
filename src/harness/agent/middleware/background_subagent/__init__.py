"""Background subagent execution middleware.

This module provides async/background execution for subagent tasks,
allowing the main agent to continue working while subagents run.
"""

from harness.agent.middleware.background_subagent.context import (
    current_background_agent_id,
    current_background_tool_call_id,
)
from harness.agent.middleware.background_subagent.event_capture import (
    SubagentEventCaptureMiddleware,
    SubagentToolResultCaptureMiddleware,
)
from harness.agent.middleware.background_subagent.middleware import (
    BackgroundSubagentMiddleware,
)
from harness.agent.middleware.background_subagent.orchestrator import (
    BackgroundSubagentOrchestrator,
)
from harness.agent.middleware.background_subagent.registry import (
    BackgroundTask,
    BackgroundTaskRegistry,
)
from harness.agent.middleware.background_subagent.steering import (
    SubagentSteeringMiddleware,
)
from harness.agent.middleware.background_subagent.tools import (
    create_task_output_tool,
)

__all__ = [
    "BackgroundSubagentMiddleware",
    "BackgroundSubagentOrchestrator",
    "BackgroundTask",
    "BackgroundTaskRegistry",
    "SubagentSteeringMiddleware",
    "SubagentEventCaptureMiddleware",
    "SubagentToolResultCaptureMiddleware",
    "create_task_output_tool",
    "current_background_agent_id",
    "current_background_tool_call_id",
]
