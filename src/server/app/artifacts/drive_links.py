"""The Drive's side of sharing a file by link: which files of a space are
shared, and a file's link, made private the first time someone opens Share.

Everything after that (what a publish would carry, publishing, versions, who
it opens to, stopping) is the artifact routes' in ``records``, which take a
Drive link's id as they take a workspace file's. Rules: ``services/artifacts/
drive_links``.
"""

from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel, Field

from src.server.app.artifacts.models import ArtifactResponse, SharedAudience
from src.server.app.artifacts.records import db_errors, link_response
from src.server.app.drive_http import Errors
from src.server.database import artifacts as artifacts_db
from src.server.database.share_codes import share_path
from src.server.services.artifacts import drive_links
from src.server.services.drive import service as drive
from src.server.services.share_audience import shown_audience
from src.server.utils.api import CurrentUserId

router = APIRouter(prefix="/api/v1/drive", tags=["Drive"])


class DriveLinkCreate(BaseModel):
    id: str = Field(min_length=1, max_length=64, description="The file's entry id.")


class DriveLinkMark(BaseModel):
    """A shared file as a listing marks it."""

    artifact_id: str
    url: str
    #: Where the file is, so a folder's move can say it holds shared files.
    path: str
    audience: SharedAudience


class DriveLinksResponse(BaseModel):
    #: By the file's entry id; a file with no shared link is not in it.
    links: dict[str, DriveLinkMark]


@router.get("/{space}/links", response_model=DriveLinksResponse)
async def list_drive_links(space: str, x_user_id: CurrentUserId) -> DriveLinksResponse:
    """The space's files shared by link now, for whoever reaches the space."""
    with Errors("list shared Drive files"):
        reached = await drive.open(x_user_id, space)
        found = await artifacts_db.list_drive_links(reached.space_id)
    return DriveLinksResponse(
        links={
            a.entry_id: DriveLinkMark(
                artifact_id=a.artifact_id,
                url=share_path(a.code),
                path=a.path,
                audience=shown_audience(a.audience, a.audience_team_id),
            )
            for a in found
            if a.entry_id
        }
    )


@router.post("/{space}/links", response_model=ArtifactResponse)
async def ensure_drive_link(
    space: str, body: DriveLinkCreate, x_user_id: CurrentUserId
) -> ArtifactResponse:
    """The file's link, made private if it has none. Sharing it is
    ``POST /artifacts/{id}/publish``."""
    with Errors("open a Drive file's link"), db_errors():
        reached = await drive.open(x_user_id, space)
        entry = await drive_links.shareable(reached, body.id)
        artifact = await drive_links.ensure(reached, entry)
    return await link_response(artifact, reached, x_user_id)
