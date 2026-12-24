"""The organization's own: its activity log, its catalog and its knowledge
bases."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from src.packs import HttpPart, Pack, ServerPart

if TYPE_CHECKING:
    from src.server.services.egress.builtin_parts import AudienceSource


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


#: The word a skill's ``role_source`` (or a built-in's audience) names for
#: the roles a user holds over the catalog.
CATALOG_ROLES = "org_catalog"


def _audience_sources() -> Mapping[str, AudienceSource]:
    # No catalog write bumps a workspace's MCP config version, so a built-in
    # naming this source sees a change on a warm computer late
    # (``AudienceSource``); a skill naming it asks on every turn.
    from src.server.services.egress.builtin_parts import AudienceSource
    from src.server.services.org_catalog.rights import roles

    return {CATALOG_ROLES: AudienceSource(roles=roles)}


PACK = Pack(name="server.org", server=ServerPart(http=_http, audience_sources=_audience_sources))
