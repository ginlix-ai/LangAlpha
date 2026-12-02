"""MCP: the user's MCP servers, their connections and secrets, and the relay
a sandbox reaches an OAuth vendor through."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.egress_relay import router as egress_relay_router
    from src.server.app.mcp_builtin import router as mcp_builtin_router
    from src.server.app.mcp_catalog import router as mcp_catalog_router
    from src.server.app.mcp_icons import router as mcp_icons_router
    from src.server.app.mcp_oauth import router as mcp_oauth_router
    from src.server.app.mcp_org_connectors import router as mcp_org_connectors_router
    from src.server.app.mcp_servers import router as mcp_servers_router
    from src.server.app.user_vault import router as user_vault_router

    return HttpPart(
        routers=(
            mcp_catalog_router,  # /api/v1/mcp/servers - User-level MCP servers (Plugins backing store)
            mcp_builtin_router,  # /api/v1/mcp/builtin-servers - This build's own MCP servers, per-user toggle
            mcp_org_connectors_router,  # /api/v1/mcp/org-connectors - The organization's connectors, as a member sees them
            mcp_icons_router,  # /api/v1/mcp/server-icons/{handle} - Marks MCP servers declare, proxied
            mcp_oauth_router,  # /api/v1/mcp/servers/{name}/oauth + /api/v1/mcp/oauth/callback - MCP OAuth
            user_vault_router,  # /api/v1/mcp/vault/secrets - User-level vault (merged into sandbox pushes)
            egress_relay_router,  # /v1/egress/{grant_id} - Sandbox egress relay (relay-JWT auth, not user auth)
            mcp_servers_router,  # /api/v1/workspaces/{id}/mcp/servers - Per-workspace MCP server config
        ),
    )


PACK = Pack(
    name="server.mcp",
    server=ServerPart(
        http=_http,
        services=(
            # Refreshes expiring MCP OAuth connections ahead of the hot path; the
            # per-connection advisory try-lock dedups it across workers.
            singleton("McpOAuthRefreshSweeper", "src.server.services.mcp_oauth.sweep"),
            # Has a model describe MCP servers; a claim on each job's row under its
            # scope's advisory lock dedups it across workers.
            singleton("McpDescriptionWorker", "src.server.services.mcp_descriptions.worker"),
        ),
    ),
)
