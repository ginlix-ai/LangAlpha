"""Shared workspaces and their members."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.shared_workspaces import router as shared_workspaces_router

    return HttpPart(
        routers=(
            shared_workspaces_router,  # /api/v1/shared-workspaces, /api/v1/workspaces/{id}/members (flag shared_workspaces)
        ),
    )


PACK = Pack(name="server.shared_workspaces", server=ServerPart(http=_http))
