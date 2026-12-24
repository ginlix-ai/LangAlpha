"""Model step boundaries shared by compaction and checkpoint forks."""

from collections.abc import Sequence

from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage


def complete_step_end(messages: Sequence[BaseMessage]) -> int | None:
    """Right after the newest model step in ``messages``, the human messages
    after it aside, when that step is complete: an answer that called no tool,
    or one whose every call has its result. 0 for an incomplete step, None before any model step.
    """
    i = len(messages) - 1
    while i >= 0 and isinstance(messages[i], HumanMessage):
        i -= 1
    end = i + 1
    while i >= 0 and isinstance(messages[i], ToolMessage):
        i -= 1
    if i < 0:
        return None if end == 0 else 0
    if not isinstance(messages[i], AIMessage):
        return 0
    calls = messages[i].tool_calls
    if not calls:
        return end if end == i + 1 else 0
    answered = {m.tool_call_id for m in messages[i + 1 : end]}
    return end if all(call["id"] in answered for call in calls) else 0
