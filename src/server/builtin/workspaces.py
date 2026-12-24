"""Workspaces, and Home with the stand-in that serves while Home's computer
is away."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.home import router as home_router
    from src.server.app.workspaces import router as workspaces_router

    return HttpPart(
        routers=(
            # Ahead of the workspace routes, whose /{workspace_id} matches
            # /home too.
            home_router,  # /api/v1/workspaces/home* - Home and its stand-in
            workspaces_router,  # /api/v1/workspaces/* - Workspace CRUD
        ),
    )


PACK = Pack(
    name="server.workspaces",
    server=ServerPart(
        http=_http,
        services=(
            # Copies what Home's stand-in wrote into Home once Home's computer is
            # back; a per-user advisory lock and a guarded watermark dedup it.
            singleton("HomeHandbackSweeper", "src.server.services.home_handback"),
        ),
    ),
)
