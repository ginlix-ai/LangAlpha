"""Files: a workspace's live files, uploads into it, the file mount on its
computer, and files served under a grant."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart
from src.server.builtin._singleton import singleton


def _http() -> HttpPart:
    from src.server.app.finder import router as finder_router
    from src.server.app.livefs import router as livefs_router
    from src.server.app.workspace_files import router as workspace_files_router
    from src.server.app.workspace_files import wsfiles_router

    return HttpPart(
        routers=(
            workspace_files_router,  # /api/v1/workspaces/{id}/files/* - Live file access
            finder_router,
            livefs_router,  # /api/v1/livefs/* - Sandbox file mount (mount-token auth, not user auth)
            wsfiles_router,  # /api/v1/wsfiles/g/{grant}/{path} - Grant-gated path-style file serving
        ),
    )


PACK = Pack(
    name="server.files",
    server=ServerPart(
        http=_http,
        services=(
            # Ends uploads their browser abandoned and takes over pulls whose worker
            # died; a claim on each upload's row in Postgres dedups it across workers.
            singleton("UploadSweeper", "src.server.services.workspace_upload_pull"),
        ),
    ),
)
