"""The deployment's own data servers, as a page the agent wrote reads them.

A built-in server is this deployment's configuration, so no catalog row or
grant of the user's stands behind it: what decides is whether it is on for the
workspace and offered to the user, as a turn resolves it. One that computers
dial over HTTP themselves is called from here the same way, in the user's name.
One that is a program on the computer has no address, so a page cannot read it
there, and one behind the relay is the relay's to call.
"""

from __future__ import annotations

import anyio
from typing import Any

from harness.config.core import DATA_TOKEN_AUTH, MCPServerConfig
from harness.core.mcp_registry import MCPServerConnector, MCPToolInfo, get_global_registry
from src.server.services.egress.limits import acquire_slot
from src.server.services.egress.relay_jwt import LANE_PAGE
from src.server.services.mcp_config import ResolvedServer, State, resolve_mcp_config

#: The longest one call may take, and wait for its turn.
CALL_TIMEOUT_S = 60.0
SLOT_WAIT_S = 10.0


async def active_servers(user_id: str, workspace_id: str) -> dict[str, ResolvedServer]:
    """The servers on for the workspace, by name."""
    from src.server import runtime

    resolved = await resolve_mcp_config(runtime.agent_config, user_id, workspace_id)
    return {e.name: e for e in resolved.entries if e.state is State.ACTIVE}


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
        # anyio's, since a session closing in its cancelled scope gives up on a
        # server that answers nothing, and would otherwise keep the slot.
        with anyio.fail_after(CALL_TIMEOUT_S):
            async with MCPServerConnector(config, quiet=True).call_as(
                caller, max_bytes=max_bytes
            ) as client:
                return await client.call_tool(tool, arguments)
