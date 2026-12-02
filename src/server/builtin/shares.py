"""Shares: the owner's share links, and what a visitor opens through one."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.public import router as public_router
    from src.server.app.share_links import owner_router as share_link_owner_router
    from src.server.app.share_links import router as share_links_router

    return HttpPart(
        routers=(
            public_router,  # /api/v1/public/* - Public shared thread access (no auth)
            share_links_router,  # /api/v1/workspaces/{id}/share-links, file-grant - Owner share links
            share_link_owner_router,  # /api/v1/share-links/{code} - One of the owner's links, any workspace
        ),
    )


PACK = Pack(name="server.shares", server=ServerPart(http=_http))
