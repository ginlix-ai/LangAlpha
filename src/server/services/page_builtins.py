"""The deployment's own data servers, as a page the agent wrote reads them.

A built-in server is this deployment's configuration, so no catalog row or
grant of the user's stands behind it: what decides is whether it is on for the
workspace and offered to the user, as a turn resolves it. One that computers
dial over HTTP themselves is called from here the same way, in the user's name.
One that is a program on the computer has no address, so a page cannot read it
there, and one behind the relay is the relay's to call.
"""

from __future__ import annotations

import asyncio
from typing import Any

from harness.config.core import DATA_TOKEN_AUTH, MCPServerConfig
from harness.core.mcp_registry import MCPServerConnector, MCPToolInfo, get_global_registry
from src.server.services.egress.limits import acquire_slot
from src.server.services.egress.relay_jwt import LANE_PAGE
from src.server.services.mcp_config import Origin, State, builtin_names, resolve_mcp_config

#: The longest one call may take, and wait for its turn.
CALL_TIMEOUT_S = 60.0
SLOT_WAIT_S = 10.0


async def builtin_for(user_id: str, workspace_id: str, name: str) -> MCPServerConfig | None:
    """The built-in ``name`` stands for, while it is on for the workspace."""
    from src.server import runtime

    if name not in builtin_names(enabled_only=True):
        return None
    resolved = await resolve_mcp_config(runtime.agent_config, user_id, workspace_id)
    return next(
        (
            e.config
            for e in resolved.entries
            if e.name == name and e.origin is Origin.BUILTIN and e.state is State.ACTIVE
        ),
        None,
    )


def callable_here(config: MCPServerConfig) -> bool:
    """Whether this process may call the server itself."""
    return config.transport == "http" and bool(config.url) and not config.relay_bound


def listed_tools(name: str) -> list[MCPToolInfo] | None:
    """The server's tools as this process discovered them; None before it has."""
    registry = get_global_registry()
    connector = registry.connectors.get(name) if registry else None
    return connector.tools if connector is not None and connector.tools else None


async def call_builtin(
    config: MCPServerConfig, user_id: str, tool: str, arguments: dict[str, Any], *, max_bytes: int
) -> Any:
    """One call in ``user_id``'s name. Counted per user on the page's own
    budget, over every data server: behind them is one service, which counts
    the user's calls with the agent's."""
    caller = {"X-User-Id": user_id} if config.auth == DATA_TOKEN_AUTH else {}
    async with acquire_slot(f"builtin:{user_id}", budget_s=SLOT_WAIT_S, lane=LANE_PAGE):
        async with asyncio.timeout(CALL_TIMEOUT_S):
            async with MCPServerConnector(config, quiet=True).call_as(
                caller, max_bytes=max_bytes
            ) as client:
                return await client.call_tool(tool, arguments)
