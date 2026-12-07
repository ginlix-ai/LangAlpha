"""The ``la`` CLI: its token on every computer, and what it asks the user."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.cli_approvals import router as cli_approvals_router

    return HttpPart(
        routers=(
            cli_approvals_router,  # /api/v1/cli/approvals - What la asks the user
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
