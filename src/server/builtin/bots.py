"""Bots: named colleagues a person makes, each with one conversation."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.bots import router as bots_router

    return HttpPart(
        routers=(
            bots_router,  # /api/v1/bots/* - A person's bots, behind the bots feature
        ),
    )


PACK = Pack(name="server.bots", server=ServerPart(http=_http))
