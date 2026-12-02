"""Artifacts: a workspace file's record, its versions, publishing and
comments, and the files a version serves."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.artifact_frames import frame_router as artifact_frame_router
    from src.server.app.artifacts import router as artifacts_router
    from src.server.app.artifacts import workspace_router as artifact_records_router

    return HttpPart(
        routers=(
            artifact_records_router,  # /api/v1/workspaces/{id}/artifacts - A workspace file's artifact record (owner)
            artifacts_router,  # /api/v1/artifacts/{id}/* - Versions, publishing and comments (owner)
            artifact_frame_router,  # /api/v1/artifacts/g/{grant}/v/{seq}/{path} - A version's files, without a preview base
        ),
    )


PACK = Pack(name="server.artifacts", server=ServerPart(http=_http))
