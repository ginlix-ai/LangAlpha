"""The server's routers, included in the order their routes match: the
server's own, then each pack's, then the web app for a request none matched."""

from fastapi import FastAPI

from src.packs import HttpPart, ServerPart
from src.server.app.errors import install_oauth_refusal_handler

# Import routers
from src.server.app.threads import router as threads_router
from src.server.app.sessions import router as sessions_router
from src.server.app.utilities import health_router
from src.server.app.computers import router as computers_router
from src.server.app.computers_ssh import router as computers_ssh_router
from src.server.app.computers_browser import router as computers_browser_router
from src.server.app.workspaces import router as workspaces_router
from src.server.app.home import router as home_router
from src.server.app.workspace_files import router as workspace_files_router
from src.server.app.workspace_files import wsfiles_router
from src.server.app.attachments import router as attachments_router
from src.server.app.workspace_sandbox import router as workspace_sandbox_router
from src.server.app.workspace_browser import router as workspace_browser_router
from src.server.app.artifact_frames import frame_router as artifact_frame_router
from src.server.app.artifacts import router as artifacts_router
from src.server.app.artifacts import workspace_router as artifact_records_router
from src.server.app.workspace_sandbox import preview_redirect_router
from src.server.app.user_events import router as user_events_router
from src.server.app.cli_approvals import router as cli_approvals_router
from src.server.app.vendor_terms import router as vendor_terms_router
from src.server.app.users import router as users_router
from src.server.app.reports import router as reports_router
from src.server.app.push_devices import router as push_devices_router
from src.server.app.features import router as features_router
from src.server.app.claude_code import router as claude_code_router
from src.server.app.claude_code_computers import router as claude_code_computers_router
from src.server.app.api_keys import router as api_keys_router
from src.server.app.automations import router as automations_router
from src.server.app.oauth import router as oauth_router
from src.server.app.activity import router as activity_router
from src.server.app.org_library import router as org_library_router
from src.server.app.drive import router as drive_router
from src.server.app.drive_memo import router as drive_memo_router
from src.server.app.shared_workspaces import router as shared_workspaces_router
from src.server.app.public import router as public_router
from src.server.app.share_links import (
    owner_router as share_link_owner_router,
    router as share_links_router,
)
from src.server.app.skills import router as skills_router
from src.server.app.subagents import router as subagents_router
from src.server.app.skills import workspace_router as workspace_skills_router
from src.server.app.memo import router as memo_router
from src.server.app.memory import router as memory_router
from src.server.app.workflows import include_workflow_router
from src.server.app.egress_relay import router as egress_relay_router
from src.server.app.livefs import router as livefs_router
from src.server.app.drive_mount import router as drive_mount_router
from src.server.app.mcp_catalog import router as mcp_catalog_router
from src.server.app.mcp_builtin import router as mcp_builtin_router
from src.server.app.mcp_org_connectors import router as mcp_org_connectors_router
from src.server.app.mcp_icons import router as mcp_icons_router
from src.server.app.mcp_oauth import router as mcp_oauth_router
from src.server.app.plugins import router as plugins_router
from src.server.app.marketplace import router as marketplace_router
from src.server.app.user_vault import router as user_vault_router
from src.server.app.mcp_servers import router as mcp_servers_router
from src.server.app.search import router as search_router
from src.server.app.web_dist import serve_web_dist

# The setup step exists only where the owner sets the server up in the app.
from src.server.services.setup_settings.lifecycle import self_hosted


def include_routers(app: FastAPI, parts: tuple[ServerPart, ...]) -> tuple[HttpPart, ...]:
    """Include every router, the packs' after the server's own, and return the
    packs' routes."""
    if self_hosted():
        from src.server.app.deployment_setup import router as deployment_setup_router

        app.include_router(
            deployment_setup_router
        )  # /api/v1/setup/* - Self-hosted setup step: vendor keys, where agent code runs

    # Include all routers
    app.include_router(threads_router)  # /api/v1/threads/* - Thread CRUD, messages, control
    app.include_router(search_router)  # /api/v1/search - Conversation search (command palette)
    app.include_router(sessions_router)  # /api/v1/sessions - Active session stats
    app.include_router(home_router)  # /api/v1/workspaces/home* - Home and its stand-in
    app.include_router(workspaces_router)  # /api/v1/workspaces/* - Workspace CRUD
    app.include_router(
        computers_ssh_router
    )  # /api/v1/computers/ssh/* - Adding an SSH machine, ahead of /{computer_id}
    app.include_router(
        computers_router
    )  # /api/v1/computers/* - Computer lifecycle (the workspace routes alias these)
    app.include_router(
        computers_browser_router
    )  # /api/v1/computers/{id}/browser* - Browser choices, and bringing in an everyday browser's sign-ins
    app.include_router(
        workspace_files_router
    )  # /api/v1/workspaces/{id}/files/* - Live file access
    app.include_router(
        attachments_router
    )  # /api/v1/attachments/* - Chat composer attachments, uploaded before the message
    app.include_router(
        workspace_sandbox_router
    )  # /api/v1/workspaces/{id}/sandbox/* - Sandbox stats & packages
    app.include_router(
        workspace_browser_router
    )  # /api/v1/workspaces/{id}/sandbox/browser-* - The computer's browser
    app.include_router(
        artifact_records_router
    )  # /api/v1/workspaces/{id}/artifacts - A workspace file's artifact record (owner)
    app.include_router(
        artifacts_router
    )  # /api/v1/artifacts/{id}/* - Versions, publishing and comments (owner)
    app.include_router(users_router)  # /api/v1/users/* - User management
    app.include_router(cli_approvals_router)  # /api/v1/cli/approvals - What la asks the user
    app.include_router(vendor_terms_router)  # /api/v1/vendor-terms - Terms the user accepts
    app.include_router(reports_router)  # /api/v1/reports - Reports forwarded to the platform
    app.include_router(
        user_events_router
    )  # /api/v1/users/me/thread-events - Thread lifecycle SSE feed
    app.include_router(
        push_devices_router
    )  # /api/v1/users/me/push-devices - Phones for push notifications
    app.include_router(features_router)  # /api/v1/features/* - Feature flags (per-user resolved)
    app.include_router(claude_code_router)  # /api/v1/claude-code/* - Claude Code setup token and readiness
    app.include_router(claude_code_computers_router)  # /api/v1/claude-code/computers/* - Claude Code on own computers
    app.include_router(
        api_keys_router
    )  # /api/v1/users/me/api-keys + /api/v1/models - BYOK & model config
    app.include_router(
        automations_router
    )  # /api/v1/automations/* - Scheduled automation triggers
    app.include_router(oauth_router)  # /api/v1/oauth/* - OAuth provider connections (Codex)
    # The answer to the refusal these routes raise.
    install_oauth_refusal_handler(app)

    app.include_router(
        activity_router
    )  # /api/v1/activity - An organization's activity log (service token, no user)
    app.include_router(
        org_library_router
    )  # /api/v1/org-library - The organization library (flag org_library)
    app.include_router(drive_router)  # /api/v1/drive/* - The user's Drive (flag drive)
    app.include_router(drive_memo_router)  # /api/v1/drive/* - Its memos, records and undo
    app.include_router(
        shared_workspaces_router
    )  # /api/v1/shared-workspaces, /api/v1/workspaces/{id}/members (flag shared_workspaces)
    app.include_router(
        public_router
    )  # /api/v1/public/* - Public shared thread access (no auth)
    app.include_router(
        share_links_router
    )  # /api/v1/workspaces/{id}/share-links, file-grant - Owner share links
    app.include_router(
        share_link_owner_router
    )  # /api/v1/share-links/{code} - One of the owner's links, any workspace
    app.include_router(skills_router)  # /api/v1/skills - Available agent skills
    app.include_router(subagents_router)  # /api/v1/subagents - The user's subagents (Plugins pane)
    app.include_router(
        workspace_skills_router
    )  # /api/v1/workspaces/{id}/skills - Workspace-scoped skills
    app.include_router(
        memory_router
    )  # /api/v1/memory/* - Read agent long-term memory (user + workspace tiers)
    app.include_router(
        memo_router
    )  # /api/v1/memo/* - User-managed document memos (upload, read, write, delete, download)
    include_workflow_router(app)  # /api/v1/workflows/* - Reusable JavaScript workflows
    app.include_router(
        mcp_catalog_router
    )  # /api/v1/mcp/servers - User-level MCP servers (Plugins backing store)
    app.include_router(
        mcp_builtin_router
    )  # /api/v1/mcp/builtin-servers - This build's own MCP servers, per-user toggle
    app.include_router(
        mcp_org_connectors_router
    )  # /api/v1/mcp/org-connectors - The organization's connectors, as a member sees them
    app.include_router(
        mcp_icons_router
    )  # /api/v1/mcp/server-icons/{handle} - Marks MCP servers declare, proxied
    app.include_router(
        mcp_oauth_router
    )  # /api/v1/mcp/servers/{name}/oauth + /api/v1/mcp/oauth/callback - MCP OAuth
    app.include_router(
        user_vault_router
    )  # /api/v1/mcp/vault/secrets - User-level vault (merged into sandbox pushes)
    app.include_router(
        plugins_router
    )  # /api/v1/plugins/* - Agent Plugins packages (install/manage/export)
    app.include_router(
        marketplace_router
    )  # /api/v1/marketplace/* - Plugin catalog for the Discover tab
    app.include_router(
        egress_relay_router
    )  # /v1/egress/{grant_id} - Sandbox egress relay (relay-JWT auth, not user auth)
    app.include_router(
        livefs_router
    )  # /api/v1/livefs/* - Sandbox file mount (mount-token auth, not user auth)
    app.include_router(
        drive_mount_router
    )  # /api/v1/livefs/drive/* - Sandbox Drive mount (mount-token auth, flag drive)
    app.include_router(
        mcp_servers_router
    )  # /api/v1/workspaces/{id}/mcp/servers - Per-workspace MCP server config
    app.include_router(health_router)  # /health - Health check
    app.include_router(
        preview_redirect_router
    )  # /api/v1/preview/{workspace_id}/{port} - Old preview URLs, redirected to /a/<code>
    app.include_router(
        wsfiles_router
    )  # /api/v1/wsfiles/g/{grant}/{path} - Grant-gated path-style file serving
    app.include_router(
        artifact_frame_router
    )  # /api/v1/artifacts/g/{grant}/v/{seq}/{path} - A version's files, without a preview base

    https = _include_packs(app, parts)

    # Last, and only ever reached by a request no route above matched.
    serve_web_dist(app)
    return https


def _include_packs(app: FastAPI, parts: tuple[ServerPart, ...]) -> tuple[HttpPart, ...]:
    """Include each pack's routers and return the packs' routes.

    After the server's own routes, so no pack's route answers a request one
    of those matches.
    """
    https = tuple(part.http() for part in parts if part.http is not None)
    for http in https:
        for router in http.routers:
            app.include_router(router)
    return https
