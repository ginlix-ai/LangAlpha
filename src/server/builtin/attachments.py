"""Attachments: what the chat composer uploads before its message is sent."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.attachments import router as attachments_router

    return HttpPart(
        routers=(
            attachments_router,  # /api/v1/attachments/* - Chat composer attachments, uploaded before the message
        ),
    )


PACK = Pack(
    name="server.attachments",
    server=ServerPart(
        http=_http,
        services=(
            # Ends chat attachments their composer abandoned and drops the bytes of
            # ones past use; a claim on each row in Postgres dedups it across workers.
            singleton("AttachmentSweeper", "src.server.services.chat_attachments"),
        ),
    ),
)
