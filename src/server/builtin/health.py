"""Health: whether this worker answers, and how blocked its loop is."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.utilities import health_router

    return HttpPart(
        routers=(
            health_router,  # /health - Health check
        ),
    )


PACK = Pack(
    name="server.health",
    server=ServerPart(
        http=_http,
        services=(
            # Tells apart "Redis is slow" from "this worker's loop was blocked", which
            # read identically at the redis-py boundary.
            singleton("EventLoopLagMonitor", "src.observability.loop_lag"),
        ),
    ),
)
