"""What the desk pack adds: its routes, its table and its agent part."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.packs.desk.agent import AGENT


def _http() -> HttpPart:
    from src.packs.desk.routes import router

    return HttpPart(routers=(router,))


PACK = Pack(
    name="desk", agent=AGENT, server=ServerPart(http=_http, tables=("desk_plans",))
)
