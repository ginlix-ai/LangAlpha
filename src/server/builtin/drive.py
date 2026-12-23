"""The user's Drive: its files and memos, and its mount on their computers."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.drive import router as drive_router
    from src.server.app.drive_memo import router as drive_memo_router
    from src.server.app.drive_mount import router as drive_mount_router
    from src.server.app.drive_pages import router as drive_pages_router

    return HttpPart(
        routers=(
            drive_router,  # /api/v1/drive/* - The user's Drive (flag drive)
            drive_memo_router,  # /api/v1/drive/* - Its memos, records and undo
            drive_pages_router,  # /api/v1/drive-pages/* - The files a framed Drive page uses
            drive_mount_router,  # /api/v1/livefs/drive/* - Sandbox Drive mount (mount-token auth, flag drive)
        ),
    )


def _knowledge_takedowns() -> None:
    from src.server.services.drive import knowledge_takedown

    knowledge_takedown.register_outbox_executors()


PACK = Pack(
    name="server.drive",
    server=ServerPart(http=_http, outbox_executors=(_knowledge_takedowns,)),
)
