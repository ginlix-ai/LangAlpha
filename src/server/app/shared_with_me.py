"""The person's list of files others share with them.

- GET    /api/v1/shared-with-me         - the list
- PUT    /api/v1/shared-with-me/{code}  - they opened a link: listed, back on the list if removed
- DELETE /api/v1/shared-with-me/{code}  - off their list; the file and its link are untouched
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import APIRouter
from pydantic import BaseModel

from src.server.app.drive_http import Errors
from src.server.app.share_access import resolve_link
from src.server.database import shared_with_me as rows
from src.server.database.share_links import KIND_APP
from src.server.services import shared_with_me
from src.server.services.share_audience import shown_audience
from src.server.utils.api import CurrentUserId

router = APIRouter(prefix="/api/v1/shared-with-me", tags=["Share Links"])


class SharedWithMeFile(BaseModel):
    code: str
    name: str
    audience: Literal["public", "organization", "team"]
    audience_name: str | None
    shared_by: str | None
    #: When what the link shows was last published.
    updated_at: datetime
    #: None for a file a team was given that the person has not opened yet.
    opened_at: datetime | None


class SharedWithMe(BaseModel):
    files: list[SharedWithMeFile]
    #: The list holds only the most recent.
    truncated: bool


@router.get("", response_model=SharedWithMe)
async def list_shared_with_me(caller: CurrentUserId) -> SharedWithMe:
    with Errors("list what is shared with you"):
        found, truncated = await shared_with_me.listed(caller)
    return SharedWithMe(
        files=[
            SharedWithMeFile(
                code=row.file.code,
                name=row.file.name,
                audience=shown_audience(row.file.audience, row.file.audience_team_id),
                audience_name=row.audience_name,
                shared_by=row.shared_by,
                updated_at=row.file.updated_at,
                opened_at=row.file.opened_at,
            )
            for row in found
        ],
        truncated=truncated,
    )


@router.put("/{code}", status_code=204)
async def note_opened(code: str, caller: CurrentUserId) -> None:
    """404 for a link that does not open for the caller. Nothing is kept of a
    file they reach themselves, a conversation or an app: none is listed."""
    access = await resolve_link(code, user_id=caller)
    if access is None or access.link.kind == KIND_APP:
        return
    if access.owner or access.place is not None:
        return
    with Errors("list a shared file"):
        await rows.opened(caller, access.link.code)


@router.delete("/{code}", status_code=204)
async def remove_from_list(code: str, caller: CurrentUserId) -> None:
    with Errors("take a shared file off the list"):
        await rows.removed(caller, code)
