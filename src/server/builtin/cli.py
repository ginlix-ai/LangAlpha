"""The ``la`` CLI: its token on every computer, what it asks the user,
where ``send_message`` reaches people and where ``message_agent`` reaches,
and the ``la <app>`` commands it passes to the messaging service."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.agent_targets import router as agent_targets_router
    from src.server.app.app_cli import router as app_cli_router
    from src.server.app.cli_approvals import router as cli_approvals_router
    from src.server.app.cli_vault import router as cli_vault_router
    from src.server.app.message_targets import router as message_targets_router

    return HttpPart(
        routers=(
            cli_approvals_router,  # /api/v1/cli/approvals - What la asks the user
            cli_vault_router,  # /api/v1/cli/vault - `la vault`: names, and asking for a secret
            app_cli_router,  # /api/v1/apps/{app}/cli - `la <app>`, passed to the messaging service
            message_targets_router,  # /api/v1/message-targets - `la message targets`: where send_message reaches people
            agent_targets_router,  # /api/v1/message-agents - `la message agents`: where message_agent reaches
        ),
    )


PACK = Pack(
    name="server.cli",
    server=ServerPart(
        http=_http,
        services=(
            # Keeps running sandboxes' tokens for the `la` CLI fresh between turns,
            # on every deployment; a claim on each computer's row in Postgres
            # dedups it across workers.
            singleton("CliTokenSweeper", "src.server.services.cli_token_sweep"),
        ),
    ),
)
