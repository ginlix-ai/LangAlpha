"""The setup step: the vendor keys and the sandbox a self-hoster sets in the
app."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    # The setup step exists only where the owner sets the server up in the app.
    from src.server.services.setup_settings.lifecycle import self_hosted

    if not self_hosted():
        return HttpPart()
    from src.server.app.deployment_setup import router as deployment_setup_router

    return HttpPart(
        routers=(
            deployment_setup_router,  # /api/v1/setup/* - Self-hosted setup step: vendor keys, where agent code runs
        ),
    )


PACK = Pack(name="server.setup", server=ServerPart(http=_http))
