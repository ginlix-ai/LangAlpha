"""Conversation search, as the command palette asks it."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.search import router as search_router

    return HttpPart(
        routers=(
            search_router,  # /api/v1/search - Conversation search (command palette)
        ),
    )


PACK = Pack(
    name="server.search",
    server=ServerPart(
        http=_http,
        services=(
            # Indexes for conversation search the turns their settle missed, and
            # backfills older ones; an advisory lock keeps it to one worker a pass.
            singleton("ThreadSearchSweeper", "src.server.services.search.sweep"),
        ),
    ),
)
