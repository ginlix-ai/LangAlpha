"""Computers: their lifecycle and sandboxes, the SSH machines added as one,
their previews, and the sweeps that keep their tokens, tunnels and abandoned
sandboxes in order."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.computer_moves import router as computer_moves_router
    from src.server.app.computers import router as computers_router
    from src.server.app.computers_ssh import router as computers_ssh_router
    from src.server.app.computers_ssh_health import router as computers_ssh_health_router
    from src.server.app.workspace_sandbox import preview_redirect_router
    from src.server.app.workspace_sandbox import router as workspace_sandbox_router

    return HttpPart(
        routers=(
            computers_ssh_router,  # /api/v1/computers/ssh/* - Adding an SSH machine, ahead of /{computer_id}
            computers_ssh_health_router,  # A machine's signed failure report and its diagnostics
            computers_router,  # /api/v1/computers/* - Computer lifecycle (the workspace routes alias these)
            computer_moves_router,  # /api/v1/computers/{id}/move - Moving a whole computer to another
            workspace_sandbox_router,  # /api/v1/workspaces/{id}/sandbox/* - Sandbox stats & packages
            preview_redirect_router,  # /api/v1/preview/{workspace_id}/{port} - Old preview URLs, redirected to /a/<code>
        ),
    )


PACK = Pack(
    name="server.computers",
    server=ServerPart(
        http=_http,
        services=(
            # Keeps running sandboxes' data tokens fresh between turns; a
            # claim on each computer's row in Postgres dedups it across workers.
            singleton("DataTokenSweeper", "src.server.services.data_token_sweep"),
            # Takes tunnels no computer uses off their machines; a claim on each
            # tunnel's row in Postgres dedups it across workers.
            singleton("TunnelSweeper", "src.server.services.ssh_tunnel_sweep"),
            # Keeps a tunneled machine's status with its connection; the
            # status write's fence in Postgres dedups it across workers.
            singleton("TunnelStatusReconciler", "src.server.services.ssh_tunnel_status"),
            # Deletes sandboxes a create gave up on once their provider lets it; a
            # claim on each row in Postgres dedups it across workers.
            singleton("AbandonedSandboxSweeper", "src.server.services.abandoned_sandbox_sweep"),
            singleton("RuntimeUpgradeScanner", "src.server.services.runtime_upgrade"),
            # Moves Linux machines' own helpers to the release served here; a
            # claim on each tunnel's row in Postgres dedups it across workers.
            singleton("HelperUpdateSweeper", "src.server.services.ssh_helper_updates"),
        ),
    ),
)
