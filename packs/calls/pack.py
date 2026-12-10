"""What the calls pack adds: its routes, its tables and its agent part."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.packs.calls.agent import AGENT


def _http() -> HttpPart:
    from src.packs.calls.routes import router

    return HttpPart(routers=(router,))


PACK = Pack(
    name="calls",
    agent=AGENT,
    server=ServerPart(
        http=_http,
        tables=("calls_meetings", "calls_summaries", "calls_preferences"),
    ),
)
