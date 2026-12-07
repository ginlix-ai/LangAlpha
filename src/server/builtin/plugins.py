"""Plugins: the Agent Plugins packages the user installs, and the catalog
they are found in."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.marketplace import router as marketplace_router
    from src.server.app.plugins import router as plugins_router

    return HttpPart(
        routers=(
            plugins_router,  # /api/v1/plugins/* - Agent Plugins packages (install/manage/export)
            marketplace_router,  # /api/v1/marketplace/* - Plugin catalog for the Discover tab
        ),
    )


PACK = Pack(name="server.plugins", server=ServerPart(http=_http))
