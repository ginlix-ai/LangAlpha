"""What the usage pack adds: one read-only route. It owns no table; it reads
``conversation_usages``, which the server writes for every turn."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.packs.usage.routes import router

    return HttpPart(routers=(router,))


PACK = Pack(name="usage", server=ServerPart(http=_http))
