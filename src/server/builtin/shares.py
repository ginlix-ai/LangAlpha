"""Shares: the owner's share links, and what a visitor opens through one."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.link_copies import router as link_copies_router
    from src.server.app.link_opens import router as link_opens_router
    from src.server.app.public import router as public_router
    from src.server.app.share_links import owner_router as share_link_owner_router
    from src.server.app.share_links import router as share_links_router
    from src.server.app.shared_with_me import router as shared_with_me_router

    return HttpPart(
        routers=(
            public_router,  # /api/v1/public/* - Public shared thread access (no auth)
            share_links_router,  # /api/v1/workspaces/{id}/share-links, file-grant - Owner share links
            share_link_owner_router,  # /api/v1/share-links/{code} - One of the owner's links, any workspace
            link_opens_router,  # /api/v1/share-links/{code}/opens - Where a link opens for whoever asks
            link_copies_router,  # /api/v1/share-links/{code}/copy - Save a copy of a shared file
            shared_with_me_router,  # /api/v1/shared-with-me - The files others share with you
        ),
    )


PACK = Pack(name="server.shares", server=ServerPart(http=_http))
