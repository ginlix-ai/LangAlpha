"""The browser every computer has: watching and driving it, and the
choices its computer keeps for it."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.computers_browser import router as computers_browser_router
    from src.server.app.workspace_browser import router as workspace_browser_router

    return HttpPart(
        routers=(
            computers_browser_router,  # /api/v1/computers/{id}/browser* - Browser choices, and bringing in an everyday browser's sign-ins
            workspace_browser_router,  # /api/v1/workspaces/{id}/sandbox/browser-* - The computer's browser
        ),
    )


PACK = Pack(name="server.browser", server=ServerPart(http=_http))
