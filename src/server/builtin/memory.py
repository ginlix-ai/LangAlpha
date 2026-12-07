"""The agent's long-term memory, the user's and a workspace's."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.memory import router as memory_router

    return HttpPart(
        routers=(
            memory_router,  # /api/v1/memory/* - Read agent long-term memory (user + workspace tiers)
        ),
    )


PACK = Pack(name="server.memory", server=ServerPart(http=_http))
