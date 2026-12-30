"""Where a share link opens in the app for whoever is asking, and what to call
it before they open it.

``GET /api/v1/share-links/{code}/opens``, for any signed-in person. Pasting a
link into the app's search asks here, so this only reads: it mints no grant
and starts no app, which the public metadata route (``app/public``) does. Who
may open the link is that route's rule, asked of the same functions.

What a person reaches themselves opens where it lives (``place``): a Drive
file in its Drive, a workspace's in the workspace, a conversation as itself.
Anything else opens as the page its link shows.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from fastapi import APIRouter
from pydantic import BaseModel, Field

from src.server.app.drive_http import Errors
from src.server.app.public import shared_thread_link
from src.server.app.share_access import DriveAt, LinkAccess, WorkspaceAt, resolve_link
from src.server.database.artifacts import get_version
from src.server.database.share_links import KIND_APP, KIND_FILE
from src.server.database.shared_workspaces import is_holder
from src.server.database.user import names_of
from src.server.database.workspace import get_workspace
from src.server.services.account import AccountUnknown, account_for
from src.server.services.share_audience import (
    ORGANIZATION,
    PUBLIC,
    audience_name,
    shown_audience,
)
from src.server.services.shared_workspaces.access import thread_access, verdict
from src.server.utils.api import CurrentUserId

router = APIRouter(prefix="/api/v1/share-links", tags=["Share Links"])


class DrivePlace(BaseModel):
    kind: Literal["drive"] = "drive"
    #: The space by its folder, as a Drive address may name it.
    space: str
    path: str
    #: The team's or organization's name; None for the person's own Drive.
    name: str | None


class WorkspacePlace(BaseModel):
    kind: Literal["workspace"] = "workspace"
    workspace_id: str
    path: str
    name: str | None


class ThreadPlace(BaseModel):
    kind: Literal["thread"] = "thread"
    thread_id: str


Place = Annotated[DrivePlace | WorkspacePlace | ThreadPlace, Field(discriminator="kind")]


class LinkOpens(BaseModel):
    kind: Literal["file", "app", "thread"]
    name: str | None
    #: Who the link opens to; None while it is not shared.
    audience: Literal["public", "organization", "team"] | None = None
    #: The organization's or team's name, to a member it opens to.
    audience_name: str | None = None
    #: Whose it is, said only to a member the link opens to: a public link
    #: names nobody.
    shared_by: str | None = None
    place: Place | None = None


def _file_place(access: LinkAccess, workspace: dict[str, Any]) -> Place | None:
    link = access.link
    match access.place:
        case DriveAt(folder, path, name):
            return DrivePlace(space=folder, path=path, name=name)
        case WorkspaceAt(workspace_id, path, name):
            return WorkspacePlace(workspace_id=workspace_id, path=path, name=name)
    if access.owner and link.kind == KIND_FILE:
        return WorkspacePlace(
            workspace_id=link.workspace_id, path=link.path or "", name=workspace.get("name")
        )
    return None


async def _audience_name(caller: str, stored: str | None, team_id: str | None) -> str | None:
    """``audience_name``, left out while the caller's account cannot be read,
    as nothing turns on it."""
    if stored is None:
        return None
    try:
        return audience_name(await account_for(caller), stored, team_id)
    except AccountUnknown:
        return None


async def _person(owner_id: str | None) -> str | None:
    """A person's name; None for what several people hold."""
    if owner_id is None or is_holder(owner_id):
        return None
    return (await names_of([owner_id])).get(owner_id)


async def _name(access: LinkAccess) -> str:
    """The file's name, by the version they see to whoever sees that one: a
    Drive file may have been renamed since."""
    link, artifact = access.link, access.link.artifact
    if not access.owner and access.place is None and artifact is not None:
        shown = await get_version(artifact.artifact_id, artifact.shared_seq)
        if shown is not None:
            return shown.entry_path.rsplit("/", 1)[-1]
    return link.display_title


@router.get("/{code}/opens", response_model=LinkOpens)
async def link_opens(code: str, caller: CurrentUserId) -> LinkOpens:
    """404 for a link that does not open for the caller, whatever the reason."""
    access = await resolve_link(code, user_id=caller)
    if access is None:
        return await _thread_opens(code, caller)
    link, artifact = access.link, access.link.artifact
    stored = audience = team_id = None
    if link.shared and artifact is not None:
        stored, team_id = artifact.audience, artifact.audience_team_id
        audience = shown_audience(stored, team_id)
    with Errors("read where a link opens"):
        workspace = (await get_workspace(link.workspace_id) if link.workspace_id else None) or {}
    owner_id = link.owner_id or workspace.get("user_id")
    return LinkOpens(
        kind="app" if link.kind == KIND_APP else "file",
        name=await _name(access),
        audience=audience,
        audience_name=await _audience_name(caller, stored, team_id),
        shared_by=await _person(owner_id) if access.member else None,
        place=_file_place(access, workspace),
    )


async def _thread_opens(token: str, caller: str) -> LinkOpens:
    thread, member = await shared_thread_link(token, caller)
    thread_id, owner_id = str(thread["conversation_thread_id"]), thread.get("owner_id")
    reaches = owner_id == caller or await verdict(thread_access(thread_id, caller)) == "member"
    audience = ORGANIZATION if member else PUBLIC
    return LinkOpens(
        kind="thread",
        name=thread.get("title"),
        audience=audience,
        audience_name=await _audience_name(caller, ORGANIZATION if member else None, None),
        shared_by=await _person(owner_id) if member else None,
        place=ThreadPlace(thread_id=thread_id) if reaches else None,
    )
