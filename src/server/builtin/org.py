"""The organization's own: its activity log, its catalog and its knowledge
bases."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.activity import router as activity_router
    from src.server.app.knowledge import router as knowledge_router
    from src.server.app.org_catalog import console_router as org_console_router
    from src.server.app.org_catalog import router as org_catalog_router

    return HttpPart(
        routers=(
            activity_router,  # /api/v1/activity - An organization's activity log (service token, no user)
            org_catalog_router,  # /api/v1/org-catalog - The organization catalog (flag org_library)
            org_console_router,  # /api/v1/org-library/service - The console's view of the catalog (service token)
            knowledge_router,  # /api/v1/knowledge - Organization and team knowledge bases (flag org_library)
        ),
    )


PACK = Pack(name="server.org", server=ServerPart(http=_http))
