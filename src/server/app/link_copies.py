"""Saving a copy of a file someone shared by link.

``POST /api/v1/share-links/{code}/copy``: the version the link's visitors see,
with everything it uses, as new files of the caller's own in a Drive space
they may change or at the top of a workspace of theirs. Whoever may open the
link may copy it, as they may download it; the copy keeps no tie to it.

A workspace takes one only while its computer is running, as an upload does,
or on its way up, which the copy waits for: a stopped one is never woken here.
"""

from __future__ import annotations

import asyncio
import logging
import shlex
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any, Literal

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from harness.core.sandbox import RetryPolicy
from src.server.app.drive_http import Errors
from src.server.app.link_opens import DrivePlace, WorkspacePlace
from src.server.app.public import latest_shared_version
from src.server.app.share_access import LINK_NOT_FOUND, resolve_link
from src.server.app.workspace_files._shared import RoutePaths, work_dir_for
from src.server.database.artifacts import Version, shared_version_files
from src.server.database.blob_keys import BlobError
from src.server.database.drive.trash import beside
from src.server.database.share_links import KIND_DRIVE, ShareLink
from src.server.database.workspace import get_workspace
from src.server.models.workspace import WorkspaceStatus, served_from_mirror
from src.server.ports.workspace_layout import WorkspaceLayoutUnavailable
from src.server.services.artifacts.following import keep_updated_after_change
from src.server.services.artifacts.saved_copy import (
    CopiedFile,
    Names,
    SavedCopy,
    copy_of,
    names_in_drive,
    names_in_workspace,
)
from src.server.services.drive import from_link
from src.server.services.drive import service as drive
from src.server.services.persistence.transfer import scan_cap_bytes
from src.server.services.workspace_files import (
    acquire_sandbox,
    acquire_sandbox_to_change,
    not_running_for_upload,
    previous_dir_names_of,
    reached_workspace_on_computer,
    record_fs_bytes,
)
from src.server.utils.api import CurrentUserId
from src.server.utils.error_sanitization import sandbox_failure_http
from src.utils.storage import is_storage_enabled

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/share-links", tags=["Share Links"])

#: Names tried beside a taken one in a workspace.
_NAMES_TRIED = 100
_WRITES_AT_ONCE = 4


class ToDrive(BaseModel):
    kind: Literal["drive"]
    #: The space by its id or folder, and the folder in it.
    space: str = "personal"
    folder: str = Field("", max_length=1024)


class ToWorkspace(BaseModel):
    kind: Literal["workspace"]
    workspace_id: str


class CopyRequest(BaseModel):
    to: Annotated[ToDrive | ToWorkspace, Field(discriminator="kind")]


@router.post("/{code}/copy", response_model=DrivePlace | WorkspacePlace)
async def copy_link(
    code: str, body: CopyRequest, caller: CurrentUserId
) -> DrivePlace | WorkspacePlace:
    """Where the published file's copy is. 404 for a link that opens no
    published file for the caller. Where it goes is judged before any of it is
    read, so no byte is held for a copy that is refused or that waits for a
    computer."""
    link = await _opened(code, caller)
    with Errors("save a copy of a shared file"):
        if body.to.kind == "drive":
            space = await drive.open(caller, body.to.space)
            drive.refuse_read_only(space)
            async with _held_copy(link) as copy:
                return await _into_drive(copy, space, body.to.folder, caller)
        await _running(body.to.workspace_id, caller)
        # A computer on its way up takes minutes, in which the link may have
        # stopped opening for them.
        async with _held_copy(await _opened(code, caller)) as copy:
            return await _into_workspace(copy, body.to.workspace_id, caller)


async def _opened(code: str, caller: str) -> ShareLink:
    access = await resolve_link(code, user_id=caller)
    # Taken to the file because they reach it, not because it is shared with
    # them: what was published is not theirs to have.
    if access is None or (access.owner and access.place is not None):
        raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
    return access.link


@asynccontextmanager
async def _held_copy(link: ShareLink) -> AsyncIterator[SavedCopy]:
    """What the link's visitors see, as a copy whose bytes are held until the
    block ends."""
    artifact, version = await latest_shared_version(link.artifact)
    async with drive.holding(version.byte_len):
        files = await shared_version_files(artifact)
        if version.entry_path not in files:
            # Stopped or updated since it was read.
            raise HTTPException(status_code=404, detail=LINK_NOT_FOUND)
        try:
            copy = await copy_of(version, files, await _names(link, version))
        except BlobError as e:
            logger.warning("Shared artifact %s could not be copied: %s", artifact.artifact_id, e)
            raise HTTPException(status_code=503, detail="File unavailable") from None
        yield copy


async def _names(link: ShareLink, version: Version) -> Names:
    if link.kind == KIND_DRIVE:
        return names_in_drive(version.folders_dropped)
    workspace = await get_workspace(link.workspace_id)
    try:
        # Its documents may spell a file by where it is on its computer.
        return names_in_workspace(work_dir_for(workspace or {}), previous_dir_names_of(workspace))
    except WorkspaceLayoutUnavailable:
        return names_in_workspace()


async def _into_drive(copy: SavedCopy, space: drive.Space, folder: str, caller: str) -> DrivePlace:
    files = await asyncio.to_thread(copy.spelled)
    top = await from_link.add_files(
        space,
        f"{folder}/{copy.name}",
        [from_link.NewFile(f.path, f.data, f.content_type) for f in files],
        actor=drive.Actor(kind="person", user_id=caller, via="app"),
        folder=copy.folder,
    )
    return DrivePlace(
        space=space.folder, path=f"{top}/{copy.entry}" if copy.folder else top, name=space.name
    )


async def _running(workspace_id: str, caller: str) -> None:
    """Refuse a workspace the caller may not change or that is not running,
    once one on its way up is there."""
    workspace, _ = await reached_workspace_on_computer(workspace_id, caller)
    status = workspace.get("status")
    if status == WorkspaceStatus.STARTING:
        # Starting for someone already, as it can still read just after a
        # start the caller asked for: waited for before the folder is held,
        # which the start may yet have to move.
        sandbox, _ = await acquire_sandbox(workspace_id, caller, "upload")
        try:
            await sandbox.wait_ready()
        except Exception as e:
            raise sandbox_failure_http(e) from e
    elif served_from_mirror(status):
        raise not_running_for_upload(workspace)


async def _into_workspace(copy: SavedCopy, workspace_id: str, caller: str) -> WorkspacePlace:
    async with acquire_sandbox_to_change(workspace_id, caller, "upload") as (sandbox, workspace):
        work_dir = RoutePaths.of(workspace, caller).work_dir.rstrip("/")
        name = await _claimed(sandbox, work_dir, copy.name, folder=copy.folder)
        try:
            files = await asyncio.to_thread(copy.spelled, name)
            # A file the next backup would drop is refused here, as an upload is.
            cap = scan_cap_bytes(sandbox, blobs_on=is_storage_enabled())
            if cap is not None and any(len(f.data) > cap for f in files):
                raise HTTPException(
                    status_code=413, detail=f"A file here is at most {cap // (1024 * 1024)} MB"
                )
            await _write(sandbox, f"{work_dir}/{name}", files, folder=copy.folder)
        except BaseException:
            # Only what this request just made is there.
            await asyncio.shield(_cleared(sandbox, f"{work_dir}/{name}"))
            raise
    record_fs_bytes("upload", sum(len(f.data) for f in copy.files))
    keep_updated_after_change(workspace_id=workspace_id, user_id=caller)
    return WorkspacePlace(
        workspace_id=workspace_id,
        path=f"{name}/{copy.entry}" if copy.folder else name,
        name=workspace.get("name"),
    )


async def _cleared(sandbox: Any, target: str) -> None:
    """Take a failed copy's files away. Failing at it is logged alone: what the
    caller is told is why the copy failed."""
    try:
        await sandbox._exec_call(
            f"rm -rf -- {shlex.quote(target)}", 10, retry_policy=RetryPolicy.SAFE
        )
    except Exception as e:
        logger.warning("A failed copy was left in a workspace: %s", e)


async def _claimed(sandbox: Any, work_dir: str, name: str, *, folder: bool) -> str:
    """``name``, or the first numbered name beside it that nothing in the
    workspace has, made there at once so no other writer takes it."""
    names = [name, *(beside(name, n, folder=folder) for n in range(2, _NAMES_TRIED + 1))]
    make = 'mkdir -- "$t"' if folder else '(set -C; : > "$t")'
    tried = " ".join(shlex.quote(f"{work_dir}/{n}") for n in names)
    # Never sent again by itself: a second try would pass over the name the
    # first one took.
    result = await sandbox._exec_call(
        f"set -- {tried}; i=0; for t in \"$@\"; do if {make} 2>/dev/null; "
        "then echo \"$i\"; exit 0; fi; i=$((i+1)); done; exit 1",
        10,
        retry_policy=RetryPolicy.UNSAFE,
    )
    taken = str(getattr(result, "stdout", "") or "").strip()
    if getattr(result, "exit_code", None) != 0 or not taken.isdigit():
        raise HTTPException(status_code=409, detail=f"No free name beside {name}")
    return names[int(taken)]


async def _write(sandbox: Any, target: str, files: list[CopiedFile], *, folder: bool) -> None:
    at = {f.path: f"{target}/{f.path}" if folder else target for f in files}
    parents = {p.rsplit("/", 1)[0] for p in at.values()} - {target}
    if folder and parents:
        await sandbox.acreate_directories(sorted(parents))
    room = asyncio.Semaphore(_WRITES_AT_ONCE)

    async def one(path: str, data: bytes) -> None:
        async with room:
            if not await sandbox.aupload_file_bytes(path, data):
                raise HTTPException(status_code=500, detail="The copy could not be saved")

    # Every write has ended before a failure is raised, so nothing lands
    # behind the clearing away of what was made.
    done = await asyncio.gather(*(one(at[f.path], f.data) for f in files), return_exceptions=True)
    for failed in done:
        if isinstance(failed, BaseException):
            raise failed
