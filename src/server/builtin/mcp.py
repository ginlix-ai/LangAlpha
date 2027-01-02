"""MCP: the user's MCP servers, their connections and secrets, the relay a
sandbox reaches a vendor through, and the credential kinds and caller values
the base's own built-ins name."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton

if TYPE_CHECKING:
    from src.server.services.egress.builtin_parts import CallerValue, CredentialKind


def _http() -> HttpPart:
    from src.server.app.egress_relay import router as egress_relay_router
    from src.server.app.mcp_apps import router as mcp_apps_router
    from src.server.app.mcp_builtin import router as mcp_builtin_router
    from src.server.app.mcp_catalog import router as mcp_catalog_router
    from src.server.app.mcp_icons import router as mcp_icons_router
    from src.server.app.mcp_oauth import router as mcp_oauth_router
    from src.server.app.mcp_org_connectors import router as mcp_org_connectors_router
    from src.server.app.mcp_page_reads import router as mcp_page_reads_router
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
            mcp_apps_router,  # /api/v1/workspaces/{id}/mcp/servers/{name}/app - A connector's page in the chat
            mcp_page_reads_router,  # /api/v1/workspaces/{id}/mcp/page-reads - What a page the agent wrote reads from the user's connectors
        ),
    )


def _credential_kinds() -> Mapping[str, CredentialKind]:
    from src.server.services.egress.firecrawl_meter import FirecrawlMeter
    from src.server.services.egress.monid_meter import MonidMeter
    from src.server.services.egress.platform_accounts import (
        PlatformAccount,
        account_kind,
        shared_key_account,
    )
    from src.server.services.firecrawl_accounts import (
        firecrawl_configured,
        firecrawl_key_for,
        provision_firecrawl_account,
        recheck_firecrawl_key,
    )
    from src.server.services.monid.channels import channels

    return {
        # The Firecrawl account provisioned for the user (``plugins/firecrawl``).
        "firecrawl_account": account_kind(
            PlatformAccount(
                key_for=firecrawl_key_for,
                provision=provision_firecrawl_account,
                recheck_key=recheck_firecrawl_key,
                configured=firecrawl_configured,
                meter=FirecrawlMeter(),
                vendor="firecrawl",
                name="Firecrawl",
                terms_url="https://www.firecrawl.dev/terms-of-service",
            )
        ),
        # The deployment's one Monid key, shared by every user (the ``monid``
        # server in ``plugins/alternative_data``): the meter and each user's
        # credits bound what a user spends on it. Off with no channel card to run.
        "monid_account": account_kind(
            shared_key_account(
                env_key="MONID_API_KEY",
                configured=lambda: bool(channels()),
                meter=MonidMeter(),
                vendor="monid",
                name="Monid",
            )
        ),
    }


def _caller_values() -> Mapping[str, CallerValue]:
    from harness.config.core import USER_ID_VALUE
    from src.server.services.egress.builtin_parts import USER_ID

    return {USER_ID_VALUE: USER_ID}


def _relay_secret() -> None:
    """A relay secret too short to key the relay stops the boot; unset is the
    relay turned off."""
    from src.server.services.egress.relay_keys import check_relay_secret_at_boot

    check_relay_secret_at_boot()


PACK = Pack(
    name="server.mcp",
    server=ServerPart(
        http=_http,
        credential_kinds=_credential_kinds,
        caller_values=_caller_values,
        boot_checks=(_relay_secret,),
        services=(
            # Refreshes expiring MCP OAuth connections ahead of the hot path; the
            # per-connection advisory try-lock dedups it across workers.
            singleton("McpOAuthRefreshSweeper", "src.server.services.mcp_oauth.sweep"),
            # Has a model describe MCP servers; a claim on each job's row under its
            # scope's advisory lock dedups it across workers.
            singleton("McpDescriptionWorker", "src.server.services.mcp_descriptions.worker"),
            # Charges paid relay calls no settle charged (stale holds, calls with
            # no thread) without waiting for the user's next turn; its take skips
            # rows another worker holds.
            singleton("PaidCallSweeper", "src.server.services.paid_call_sweep"),
        ),
    ),
)
