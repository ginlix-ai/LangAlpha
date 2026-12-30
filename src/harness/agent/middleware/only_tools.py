"""An allowlist of tools, held at every request and every call.

A turn that saves nothing (``ToolCeiling.saves_nothing``) is built with its
allowed tools alone. A middleware may add a tool of its own past that list, and
a model may call one an earlier turn or its training knows, so both are held
here too: an allowlist checked in one place is one a tool added later starts
out off.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelRequest, ModelResponse, ToolCallRequest
from langchain_core.messages import ToolMessage
from langgraph.prebuilt.tool_node import INVALID_TOOL_NAME_ERROR_TEMPLATE
from langgraph.types import Command


def _name(tool: Any) -> str:
    """A bound tool's name; a provider's own tool, a dict, may carry it in
    its ``function``."""
    if isinstance(tool, dict):
        return str(tool.get("name") or (tool.get("function") or {}).get("name") or "")
    return str(getattr(tool, "name", ""))


class OnlyToolsMiddleware(AgentMiddleware):
    """Offers the model ``names`` alone, and refuses a call to any other."""

    def __init__(self, names: frozenset[str]) -> None:
        super().__init__()
        self.names = names

    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelResponse:
        kept = [tool for tool in request.tools or () if _name(tool) in self.names]
        return await handler(request.override(tools=kept))

    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        call = request.tool_call
        if call["name"] in self.names:
            return await handler(request)
        return ToolMessage(
            content=INVALID_TOOL_NAME_ERROR_TEMPLATE.format(
                requested_tool=call["name"], available_tools=", ".join(sorted(self.names))
            ),
            tool_call_id=call["id"],
            name=call["name"],
            status="error",
        )
