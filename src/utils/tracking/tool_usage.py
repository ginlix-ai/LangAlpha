
import logging
from collections import defaultdict
from contextvars import ContextVar
from typing import Optional

logger = logging.getLogger(__name__)


# ========== Tool Usage Tracking ==========

class ToolUsageTracker:
    """
    Track tool usage counts for infrastructure cost calculation.

    This class is used to record how many times each tool is called
    during workflow execution, which is then used to calculate
    infrastructure credits (e.g., Tavily searches, analysis tools).
    """

    def __init__(self, thread_id: Optional[str] = None):
        """
        Initialize usage tracker with empty counts.

        Args:
            thread_id: Optional workflow thread identifier for tracker lookup
        """
        self.usage: dict[str, int] = defaultdict(int)
        self.thread_id = thread_id

    def record_usage(self, tool_name: str, count: int = 1) -> None:
        """
        Record tool usage.

        Args:
            tool_name: Tool class name (e.g., "TavilySearchTool")
            count: Number of uses (default: 1)
        """
        if count > 0:
            self.usage[tool_name] += count
            logger.debug(f"[ToolUsageTracker] Recorded {tool_name} x{count}")

    def get_summary(self) -> dict[str, int]:
        """
        Get usage summary as a regular dict.

        Returns:
            Dict mapping tool names to usage counts
        """
        return dict(self.usage)

    def __repr__(self) -> str:
        total_calls = sum(self.usage.values())
        return f"ToolUsageTracker(tools={len(self.usage)}, total_calls={total_calls})"


# ContextVar storage for tool usage tracker
_tool_usage_context: ContextVar[Optional[ToolUsageTracker]] = ContextVar(
    'tool_usage_context',
    default=None
)


def set_tool_tracker(tracker: Optional[ToolUsageTracker]) -> None:
    """Install a specific tracker for the current context (e.g. a per-task
    tracker inside a background subagent's asyncio.Task)."""
    _tool_usage_context.set(tracker)


def get_tool_tracker() -> Optional[ToolUsageTracker]:
    """The context's tracker, or None when nothing tracks usage."""
    tracker = _tool_usage_context.get()
    if tracker:
        logger.debug("[ToolUsageTracker] Found tracker via ContextVar")
    return tracker
