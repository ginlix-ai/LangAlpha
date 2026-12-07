"""Memos: the documents the user uploads for the agent to read."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.memo import router as memo_router

    return HttpPart(
        routers=(
            memo_router,  # /api/v1/memo/* - User-managed document memos (upload, read, write, delete, download)
        ),
    )


PACK = Pack(name="server.memo", server=ServerPart(http=_http))
