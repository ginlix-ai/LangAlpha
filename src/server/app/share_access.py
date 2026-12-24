"""What a share token authorizes: a thread, a workspace folder, and a subtree.

The file routes and the replay routes both start here, and neither of them
decides any of it for itself. A file or app link resolves here too
(``resolve_link``): a shared file opens its published versions to anyone,
never the workspace's folder. A shared Drive file's does the same, and takes
whoever reaches the file to it in their Drive while it is not shared; a
shared workspace's file does so for the people in the workspace.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException

from src.server.app.drive_http import http_error
from src.server.app.workspace_files._shared import work_dir_for
from src.server.database.conversation import get_thread_by_share_token
from src.server.database.drive.records import DriveError
from src.server.database.share_codes import is_share_code
from src.server.database.share_links import KIND_DRIVE, KIND_FILE, ShareLink, get_link
from src.server.database.workspace import get_workspace as db_get_workspace
from src.server.services.member_grants import (
    MemberGrantError,
    can_hold,
    is_thread_grant,
    verify_thread_grant,
)
from src.server.services.account import AccountUnknown, serves_public_links
from src.server.services.artifacts import drive_links
from src.server.services.share_audience import (
    LINK_NOT_FOUND,
    ORGANIZATION,
    admits_member,
    link_audience,
    members_only,
    thread_audience,
)
from src.server.services.served_paths import ShareScope, shared_path_visible
from src.server.services.shared_workspaces.access import verdict, workspace_access
from src.server.services.workspace_file_containment import contained_relative_path
from src.server.services.workspace_files import previous_dir_names_of
from src.server.ports.workspace_layout import WorkspaceLayoutUnavailable
from src.utils.error_text import single_line

logger = logging.getLogger(__name__)

# The share permission that narrows a token to part of the workspace. A token
# minted without it opens the whole workspace, which is what every token minted
# so far carries and what the shared-thread file panel browses.
SHARE_ROOT_PATH_KEY = "root_path"


async def get_shared_thread(share_token: str) -> dict[str, Any]:
    """Fetch shared thread or raise 404.

    Every route a thread token opens starts here, and none of them knows its
    viewer, so a thread whose owner may not keep public links answers as an
    unshared one, to the owner too, who reads it in the app.

    A members-only thread opens only under a member grant standing in the
    token's place (``member_grants``), which the metadata route hands a
    member; the link's own token opens nothing then, and a grant opens
    nothing once the link opens to anyone, so either change ends the other's
    access on its next request.
    """
    grant = None
    if is_thread_grant(share_token):
        try:
            grant = await verify_thread_grant(share_token)
        except MemberGrantError as e:
            logger.info("Refusing shared thread request: %s", e)
            raise HTTPException(status_code=404, detail=LINK_NOT_FOUND) from None
        share_token = grant.share_token
    thread = await get_thread_by_share_token(share_token)
    if not thread:
        raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    owner_id = thread.get("owner_id")
    if thread_audience(get_permissions(thread)) == ORGANIZATION:
        if grant is None or not await admits_member(grant.viewer_id, owner_id):
            raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    elif grant is not None or not await serves_public_links(owner_id):
        raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    return thread


def get_permissions(thread: dict[str, Any]) -> dict[str, Any]:
    """Extract permissions dict from thread record."""
    perms = thread.get("share_permissions") or {}
    if isinstance(perms, str):
        perms = json.loads(perms)
    return perms


def require_permission(perms: dict[str, Any], key: str) -> None:
    """Raise 403 if a specific permission is not granted."""
    if not perms.get(key):
        raise HTTPException(
            status_code=403,
            detail=f"Permission '{key}' not granted for this shared thread",
        )


@dataclass(frozen=True)
class SharedFileTarget:
    """One resolution of a token for the file routes, read once per request."""

    workspace: dict[str, Any]
    scope: ShareScope
    work_dir: str

    @property
    def workspace_id(self) -> str:
        return self.scope.workspace_id

    def visible(self, client_path: str) -> bool:
        return shared_path_visible(self.scope, client_path)


async def _serving_workspace(workspace_id: str) -> tuple[dict[str, Any], str]:
    """The workspace row and its serve root, or this route's uniform 404.

    A workspace whose folder cannot be established answers like a missing
    file: the caller holds no credential but the URL, and the computer root
    is not a fallback for a folder nobody could read.
    """
    try:
        workspace = await db_get_workspace(workspace_id)
    except Exception as e:
        logger.warning(
            f"Workspace read failed for shared workspace {workspace_id}: "
            f"{single_line(str(e))}"
        )
        raise HTTPException(status_code=404, detail="File not found") from None
    if not workspace:
        raise HTTPException(status_code=404, detail="Workspace not found")
    try:
        work_dir = work_dir_for(workspace)
    except WorkspaceLayoutUnavailable as e:
        logger.warning(
            f"Refusing file access to shared workspace {workspace_id}: "
            f"{single_line(str(e))}"
        )
        raise HTTPException(status_code=404, detail="File not found") from None
    return workspace, work_dir


async def resolve_shared_files(
    share_token: str,
    *,
    require_files: bool = False,
    require_download: bool = False,
) -> SharedFileTarget:
    """Resolve a share token to the thread, workspace, scope and serve root.

    The four come back together because none of them is usable alone: the
    scope is relative to the folder, and the folder comes off the workspace row
    that the response bodies already need.

    A stored root path that does not normalise is a malformed token rather than
    a missing file, and a workspace whose folder cannot be established is
    neither, but all three answer 404: this route never tells an anonymous
    caller which of its checks failed, and the computer root is not a fallback
    for a folder nobody could read.
    """
    thread = await get_shared_thread(share_token)
    perms = get_permissions(thread)

    if require_files:
        require_permission(perms, "allow_files")
    if require_download:
        require_permission(perms, "allow_download")

    workspace_id = str(thread["workspace_id"])
    workspace, work_dir = await _serving_workspace(workspace_id)

    raw_root = perms.get(SHARE_ROOT_PATH_KEY) or ""
    if not raw_root:
        return SharedFileTarget(workspace, ShareScope(workspace_id, ""), work_dir)
    root_path = contained_relative_path(
        str(raw_root), work_dir, previous_dir_names_of(workspace)
    )
    if root_path is None:
        logger.warning(
            f"Share token for workspace {workspace_id} carries an unusable "
            f"{SHARE_ROOT_PATH_KEY}; refusing file access"
        )
        raise HTTPException(status_code=404, detail="File not found")
    return SharedFileTarget(workspace, ShareScope(workspace_id, root_path), work_dir)


@dataclass(frozen=True)
class DriveAt:
    """A file as its viewer opens it in their Drive: the space's folder and
    name (None for their own) and the path in it."""

    folder: str
    path: str
    name: str | None


@dataclass(frozen=True)
class WorkspaceAt:
    """A shared workspace's file as the people in the workspace open it."""

    id: str
    path: str
    name: str | None


@dataclass(frozen=True)
class LinkAccess:
    """A link this viewer may open."""

    link: ShareLink
    #: The viewer reads the live file rather than its shared version: the
    #: workspace's owner, or for a file that is not shared to them whoever
    #: reaches it (``place``).
    owner: bool
    #: Not the owner: a member of the owner's organization, on a link that
    #: opens to members only.
    member: bool = False
    #: Where a viewer who reaches the file themselves has it, whichever of the
    #: two they read here. None for one who does not, and for the owner of a
    #: workspace of their own, who reads it at the link.
    place: DriveAt | WorkspaceAt | None = None


async def _link_workspace(workspace_id: str) -> dict[str, Any]:
    """The workspace row a link is judged by, or ``LINK_NOT_FOUND``.

    Whose it is and that it is not deleted, nothing about its folder: a
    visitor sees a published version, which opens however its computer
    stands, and the owner's own routes judge the folder for themselves.
    """
    try:
        workspace = await db_get_workspace(workspace_id)
    except Exception as e:
        logger.warning(
            f"Workspace read failed for shared link in {workspace_id}: "
            f"{single_line(str(e))}"
        )
        workspace = None
    if not workspace:
        raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    return workspace


async def resolve_link(token: str, *, user_id: str | None = None) -> LinkAccess | None:
    """The one rule for who may open a file or app link.

    None when the token is not a link at all, so the caller falls through to
    the thread rules. A private link, which an app link always is, opens for
    the workspace's owner alone, and a shared workspace's file for the people
    in it, who are taken to it there; everyone else gets ``LINK_NOT_FOUND``, as
    they do for a shared one while its owner may not keep public links. A
    members-only link opens for a member of the owner's organization, asks a
    signed-out visitor to sign in (401 ``members_only``) and is not found by
    anyone else. Ownership is judged on the workspace row, never on the link.
    A Drive file's link is ``_resolve_drive_link``'s.
    """
    if not is_share_code(token):
        return None
    link = await get_link(token)
    if link is None:
        return None
    if user_id is None and not link.shared:
        # No viewer whose ownership could open it, so no workspace read.
        raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    if link.kind == KIND_DRIVE:
        return await _resolve_drive_link(link, user_id)
    if link.workspace_id is None:
        raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    workspace = await _link_workspace(link.workspace_id)
    owner_id = workspace.get("user_id")
    if user_id is not None and owner_id == user_id:
        return LinkAccess(link, owner=True)
    place = unknown = None
    if user_id is not None and link.kind == KIND_FILE:
        inside = await verdict(workspace_access(workspace, user_id))
        if inside == "member":
            place = WorkspaceAt(link.workspace_id, link.path or "", workspace.get("name"))
        elif inside == "unknown":
            unknown = AccountUnknown()
    return await _opened(link, owner_id, user_id, place, unknown)


async def _opened(
    link: ShareLink,
    owner_id: str | None,
    user_id: str | None,
    place: DriveAt | WorkspaceAt | None,
    unknown: HTTPException | None,
) -> LinkAccess:
    """What a link is to anyone but the owner of the workspace its file is in.
    While it is shared with them they see the published version, the people
    who have the file (``place``) included, so all of them talk about one
    page. Whoever has it and is not admitted (it is not shared, or to a team
    they are not in) is taken to the file. ``unknown``, where it could not be
    told whether they have it, is raised in place of a refusal that may be
    wrong."""
    try:
        member = await _admitted(link, owner_id, user_id)
    except HTTPException as e:
        if e.status_code != 404:
            raise
        if unknown is not None:
            raise unknown from e
        if place is None:
            raise
        return LinkAccess(link, owner=True, place=place)
    return LinkAccess(link, owner=False, member=member, place=place)


async def _admitted(link: ShareLink, owner_id: str | None, user_id: str | None) -> bool:
    """Whether a visitor opens a shared link as a member (its audience is the
    organization, or one team of it) rather than as anyone; refused with the
    answer they get when it does not open for them."""
    if not link.shared:
        raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    artifact = link.artifact
    member = link_audience(artifact.audience if artifact else None) == ORGANIZATION
    if member:
        if user_id is None:
            raise members_only()
        team_id = artifact.audience_team_id if artifact else None
        opens = can_hold(user_id) and await admits_member(user_id, owner_id, team_id)
    else:
        opens = await serves_public_links(owner_id)
    if not opens or (
        link.kind == KIND_DRIVE and not await drive_links.drive_on(owner_id, user_id)
    ):
        raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    return member


async def _resolve_drive_link(link: ShareLink, user_id: str | None) -> LinkAccess:
    """A Drive file's link, which has no owner but the space it is in
    (``_opened``). Not found with the file in the trash (``owner_id`` None) or
    the Drive off."""
    if link.owner_id is None:
        raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    place = unknown = None
    if user_id is not None and link.artifact is not None:
        try:
            space = await drive_links.space_of(link.artifact, user_id)
        except DriveError as e:
            unknown = http_error(e)
        else:
            place = DriveAt(space.folder, link.artifact.path, space.name) if space else None
    return await _opened(link, link.owner_id, user_id, place, unknown)
