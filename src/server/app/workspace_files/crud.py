"""Authenticated workspace file CRUD routes (`/api/v1/workspaces/{id}/files*`)."""

from __future__ import annotations

import asyncio
import logging
import re
import shlex
import time
from contextlib import AsyncExitStack
from dataclasses import asdict
from datetime import UTC, datetime
from collections.abc import AsyncIterator, Sequence
from typing import Annotated, Any

import anyio
from fastapi import APIRouter, Body, File, HTTPException, Query, Request, UploadFile
from pydantic import BaseModel, Field

from src.server.services.shared_workspaces.access import workspace_access
from src.server.database.shared_workspaces import is_holder
from src.server.utils.api import CurrentUserId
from src.server.contracts.backup_failure import BackupFailure
from src.server.services.persistence.backup import backup_failure_code
from src.server.services.persistence.runtime_call import TransferRuntimeError
from src.server.services.persistence.transfer import held_bytes_budget, scan_cap_bytes
from src.server.agent_files.db_json_route import DbJsonRoute
from harness.core.sandbox.file_version import FileStamp
from harness.core.sandbox.text_write import WriteGuard, WritePreconditionFailed
from harness.core.sandbox.runtime import STREAM_CHUNK_BYTES
from harness.core.paths import logged_path
from src.server.utils.uploads import read_capped
from src.utils.storage import is_storage_enabled
from src.utils.error_text import single_line
from src.server.utils.error_sanitization import (
    COMPUTER_UNREACHABLE_HEADER,
    sandbox_failure_http,
)
from src.server.utils.file_slices import SLICES_DESCRIPTION, requested_slices
from src.server.utils.http_headers import INERT_FILE_HEADERS, content_disposition
from fastapi.responses import Response, StreamingResponse

from src.server.database.home_workspace import is_unbound
from src.server.database.computer import get_computer
from src.server.database.workspace import get_workspace as db_get_workspace
from src.server.services.workspace_manager import WorkspaceManager
from src.server.services.artifacts.following import keep_updated_after_change
from src.server.services.persistence.file import FilePersistenceService
from src.server.services.persistence.download_link import (
    live_download_link,
)
from src.server.utils.secret_redactor import (
    get_redactor,
    get_vault_secrets_for_redaction,
)
from src.utils.mime import resolve_content_type

from .file_refs import (
    ResolveFileRefRequest,
    clean_candidates,
    clean_path,
    name_glob,
    resolve_file_ref,
    visible_paths,
)
from src.server.models.workspace import served_from_mirror

from src.server.services.workspace_file_containment import (
    FileChangedWhileRead,
    FileTooLargeToServe,
    contained_absolute_path,
    contained_sandbox_paths,
    contained_listing_path,
    contained_sandbox_path,
    is_within,
    ContainedFile,
    read_contained_sandbox_file_versioned,
    read_contained_sandbox_ranges,
)
from src.server.services.served_paths import (
    is_always_hidden_path,
    is_hidden_path,
    is_text_content_type,
    is_utf8,
)
from src.server.services.workspace_files import (
    HOME_NOT_ON_COMPUTER_REASON,
    acquire_sandbox_to_change,
    FromBackup,
    contained_target,
    files_from,
    listing_marks,
    not_running_for_upload,
    reached_workspace_on_computer,
    owner_layout,
    owner_work_dir,
    previous_dir_names_of,
    record_fs_bytes,
    to_client_path,
)

from ._shared import (
    RoutePaths,
    streamed_download_budget,
    DEFAULT_READ_LIMIT_LINES,
    TOO_LARGE_DETAIL,
    MAX_UPLOAD_BYTES,
    _decode_file_text,
    previous_roots_of,
    _is_binary,
    _is_system_path,
    _requested_hidden_ok,
    _requested_system_ok,
    _present_virtual_file,
    _virtual_file,
    _virtual_files_in_scope,
    folder_unmoved,
    _build_download_response,
    _range_length,
    _ranges_response,
    _starts_as_text,
    _unsatisfiable,
    requested_byte_range,
)
from .backup_reads import (
    backup_download_link,
    backup_listing,
    backup_paths_named,
    download_from_backup,
    read_from_backup,
)
from src.server.services.warm_files import warm_sandbox

logger = logging.getLogger(__name__)

# A client that shows a backup answered for a machine that is away as one,
# read-only (``files_from``). Declared with a plain default, so a route called
# as a function reads it as False.
BackupOk = Annotated[
    bool,
    Query(
        description=(
            "Answer from the backup, marked with `source` and `unreachable`, "
            "when the workspace's computer is away. Only for a client that "
            "never edits what a backup answered."
        )
    ),
]

# A tree the scan cannot read can fail thousands of paths. The backup
# route lists this many, and its counts stay exact.
_UNSAVED_LISTED = 100


router = APIRouter(prefix="/api/v1/workspaces", tags=["Workspace Files"])


# How many times a read rewritten under it is read again for a version.
_UNVERSIONED_READ_TRIES = 3


async def _read_contained_target(
    sandbox: Any, path: str, work_dir: str, previous_dirs: Sequence[str] = ()
) -> ContainedFile:
    candidate = contained_absolute_path(path, work_dir, previous_dirs)
    if candidate is None or not sandbox.validate_path(candidate):
        raise HTTPException(status_code=404, detail="File not found")
    for _ in range(_UNVERSIONED_READ_TRIES):
        try:
            read = await read_contained_sandbox_file_versioned(
                sandbox, candidate, work_dir=work_dir
            )
        except FileTooLargeToServe:
            raise HTTPException(status_code=413, detail=TOO_LARGE_DETAIL) from None
        if read is None or read.content is None:
            raise HTTPException(status_code=404, detail="File not found")
        # Rewritten while it was read, it has no version, and an edit started
        # from it would save unchecked; read again while it may have settled.
        if read.stamp is not None:
            break
    return read


async def _load_virtual_file(route: type[DbJsonRoute], path: str, user_id: str) -> str:
    if is_holder(user_id):
        # A shared workspace's owner is a holder, whose user data no one has.
        raise HTTPException(status_code=404, detail="File not found")
    try:
        text = await route.load(path, user_id)
    except Exception:
        logger.exception("virtual file read failed", extra={"path": logged_path(path)})
        raise HTTPException(status_code=500, detail=route.read_failure) from None
    if text is None:
        raise HTTPException(status_code=404, detail="File not found")
    return text


@router.get("/{workspace_id}/files")
async def list_workspace_files(
    workspace_id: str,
    x_user_id: CurrentUserId,
    path: str = Query(".", description="Directory to list (virtual or absolute)."),
    include_system: bool = Query(
        False,
        description="Include system and dependency directories (node_modules/, .venv/, etc.).",
    ),
    pattern: str = Query(
        "**/*", description="Glob pattern (evaluated in the sandbox)."
    ),
    wait_for_sandbox: bool = Query(
        False,
        description="If True, wait for sandbox to be ready. If False, return empty list if not ready.",
    ),
    auto_start: bool = Query(
        False,
        description="If True, auto-start a stopped workspace instead of returning DB-cached files.",
    ),
    backup_ok: BackupOk = False,
) -> dict[str, Any]:
    """List files in a workspace's sandbox, or from DB if stopped or its machine is away."""

    workspace = await db_get_workspace(workspace_id)
    await workspace_access(workspace, x_user_id)

    if is_unbound(workspace):
        return {"files": [], "sandbox_ready": False, "reason": HOME_NOT_ON_COMPUTER_REASON}

    paths = RoutePaths.of(workspace, x_user_id)
    # The directory to list, folded into this workspace's folder. A listing
    # root is the one place a client names a directory rather than a file, and
    # an unfolded one reaches a sibling's folder or the machine's shared /tmp.
    requested_dir = contained_listing_path(path, paths.work_dir, paths.previous_dirs)
    if requested_dir is None:
        raise HTTPException(status_code=404, detail="Not found")

    async def live() -> dict[str, Any]:
        async with acquire_sandbox_to_change(workspace_id, x_user_id, reading=True) as (sandbox, held):
            # Fast path: return empty list if sandbox is still initializing and wait_for_sandbox=False
            # This allows CLI autocomplete to populate later without blocking startup
            if not wait_for_sandbox and not sandbox.is_ready():
                return {"files": [], "sandbox_ready": False}
            files, cut = await _live_listing(sandbox, paths.at(held), path, pattern, include_system)
        return {
            "workspace_id": workspace_id,
            "path": path,
            "files": files,
            "sandbox_ready": True,
            **listing_marks(cut),
        }

    async def backup(source: FromBackup) -> dict[str, Any]:
        # Judged as the live listing judges it: a folder hidden from the
        # caller lists as a missing one, and what it holds of one is dropped.
        await paths.refuse(requested_dir, detail="Not found")
        files = await backup_listing(
            workspace_id, path, include_system, paths.work_dir, paths.previous_dirs
        )
        files = await paths.visible(files)
        files = await _with_virtual_files(files, paths.asked(path), workspace["user_id"])
        return {
            "workspace_id": workspace_id,
            "path": path,
            "files": files,
            "sandbox_ready": False,
            **source.marks,
        }

    # A start asked for reads the machine even while the workspace is stopped.
    return await files_from(
        workspace_id, workspace, live, backup, away_ok=backup_ok, stopped=not auto_start
    )


async def _live_listing(
    sandbox: Any, paths: RoutePaths, path: str, pattern: str, include_system: bool
) -> tuple[list[str], bool]:
    work_dir, previous_dirs = paths.work_dir, paths.previous_dirs
    requested_dir = contained_listing_path(path, work_dir, previous_dirs)
    if requested_dir is None:
        raise HTTPException(status_code=404, detail="Not found")
    # A folder hidden from the caller lists as a missing one does.
    await paths.refuse(requested_dir, detail="Not found")

    # Allow explicit listing of hidden internal paths (e.g. _internal/...).
    # No pre-flight health probe: ``aglob_files`` raises on an unreachable
    # sandbox rather than returning [], so the glob already reports the truth
    # and an extra round trip on every listing would buy nothing.
    allow_denied = _requested_hidden_ok(path, work_dir, previous_dirs)
    glob_root = f"{work_dir}/{requested_dir}" if requested_dir else work_dir
    # Canonicalise the root before walking it: a symlinked directory inside the
    # folder is how a contained request lists a sibling's files.
    glob_root = await contained_sandbox_path(sandbox, glob_root, work_dir=work_dir)
    if glob_root is None:
        raise HTTPException(status_code=404, detail="Not found")
    await paths.resolved(sandbox, glob_root, detail="Not found")
    listing = await sandbox.aglob_files(pattern, path=glob_root, allow_denied=allow_denied)

    allow_hidden = _requested_hidden_ok(path, work_dir, previous_dirs)

    files: list[str] = []
    for absolute_path in listing.paths:
        if not is_within(work_dir, absolute_path):
            continue
        client_path = to_client_path(sandbox, absolute_path, work_dir)

        # Always hide internal cache/bytecode/bootstrap artifacts.
        if is_always_hidden_path(client_path):
            continue

        # Hide internal SDK/package directories unless explicitly requested.
        if not allow_hidden and is_hidden_path(client_path):
            continue

        # Hide system directories unless explicitly requested or include_system=True.
        if (
            not include_system
            and _is_system_path(client_path)
            and not _requested_system_ok(path, work_dir, previous_dirs)
        ):
            continue

        files.append(client_path)

    files = await paths.visible(files)
    user_id = paths.workspace["user_id"]
    return await _with_virtual_files(files, paths.asked(path), user_id), listing.cut


async def _with_virtual_files(
    files: list[str], requested_norm: str, user_id: str
) -> list[str]:
    """Splice in the virtual DB-backed files (user profile, automations) the
    request scope covers.

    Their rows are the only copy: they don't exist on the sandbox FS, so
    aglob_files never returns them, and a backup skips their folder, so a
    stopped workspace's stored copy has none either.
    """
    for virtual_path in await _virtual_files_in_scope(requested_norm, user_id):
        if virtual_path not in files:
            files.append(virtual_path)
    return files


def _folded_refs(
    body: ResolveFileRefRequest, workspace: dict[str, Any]
) -> tuple[str, list[str], list[str]]:
    """The workspace's folder, and the reference and recent writes folded onto it."""
    work_dir = owner_work_dir(workspace)
    previous_dirs = previous_dir_names_of(workspace)
    previous_roots = previous_roots_of(workspace)
    candidates = clean_candidates(
        body.candidates, work_dir, previous_dirs, previous_roots=previous_roots
    )
    recent_writes = [
        p
        for p in (
            clean_path(w, work_dir, previous_dirs, previous_roots=previous_roots)
            for w in body.recent_writes
        )
        if p
    ]
    return work_dir, candidates, recent_writes


@router.post("/{workspace_id}/files/resolve")
async def resolve_workspace_file(
    workspace_id: str,
    x_user_id: CurrentUserId,
    body: ResolveFileRefRequest,
    backup_ok: BackupOk = False,
) -> dict[str, Any]:
    """Resolve a file reference to one workspace path, or say why it cannot.

    One name search over the live sandbox (or the persisted files of a stopped
    workspace) answers every reading of the reference at once, so the client
    never guesses from a listing that may predate the file.
    """
    workspace = await db_get_workspace(workspace_id)
    await workspace_access(workspace, x_user_id)

    if is_unbound(workspace):
        return {"status": "unavailable", "reason": HOME_NOT_ON_COMPUTER_REASON, "matches": []}

    work_dir, candidates, recent_writes = _folded_refs(body, workspace)
    if not candidates:
        raise HTTPException(status_code=400, detail="A file reference is required")

    virtual = None
    for candidate in candidates:
        if await _present_virtual_file(candidate, workspace["user_id"]):
            virtual = candidate
            break
    if virtual:
        return {
            "status": "resolved",
            "path": virtual,
            "match": "exact",
            "matches": [virtual],
        }

    name = candidates[0].rsplit("/", 1)[-1]
    route_paths = RoutePaths.of(workspace, x_user_id)

    async def resolved(
        refs: list[str], paths: list[str], writes: list[str], source: dict[str, str]
    ) -> dict[str, Any]:
        # A path the caller may not see is no match, live or from the backup.
        paths = await route_paths.visible(paths)
        return {**resolve_file_ref(refs, visible_paths(paths, refs), writes), **source}

    async def live() -> dict[str, Any]:
        async with acquire_sandbox_to_change(workspace_id, x_user_id, reading=True) as (sandbox, held):
            if not sandbox.is_ready():
                return {
                    "status": "unavailable",
                    "reason": "sandbox_starting",
                    "matches": [],
                }
            # The acquisition may have moved the folder, so the reference folds
            # again against the row it left.
            live_dir, refolded, writes = _folded_refs(body, held)
            # The search runs over this workspace's folder, canonicalised the way a
            # listing's root is: the handle's own root is the computer, which holds
            # every sibling's namesakes.
            glob_root = await contained_sandbox_path(sandbox, live_dir, work_dir=live_dir)
            if glob_root is None:
                raise HTTPException(status_code=404, detail="Not found")
            listing = await sandbox.aglob_files(name_glob(name), path=glob_root)
        paths = [
            to_client_path(sandbox, p, live_dir)
            for p in listing.paths
            if is_within(live_dir, p)
        ]
        source = {"source": "sandbox", **listing_marks(listing.cut)}
        return await resolved(refolded or candidates, paths, writes, source)

    async def backup(source: FromBackup) -> dict[str, Any]:
        paths = await backup_paths_named(workspace_id, name)
        return await resolved(candidates, paths, recent_writes, source.marks)

    return await files_from(workspace_id, workspace, live, backup, away_ok=backup_ok)


@router.get("/{workspace_id}/files/read")
async def read_workspace_file(
    workspace_id: str,
    x_user_id: CurrentUserId,
    path: str = Query(..., description="File path (virtual or absolute)."),
    offset: int = Query(0, ge=0, description="Line offset (0-based)."),
    limit: int = Query(
        DEFAULT_READ_LIMIT_LINES,
        ge=1,
        le=DEFAULT_READ_LIMIT_LINES,
        description="Max lines.",
    ),
    unlimited: bool = Query(
        False,
        description="Return the full file content without line-range pagination.",
    ),
    backup_ok: BackupOk = False,
) -> dict[str, Any]:
    """Read a file from the workspace's sandbox, or from DB if stopped or its machine is away."""

    workspace, _ = await reached_workspace_on_computer(workspace_id, x_user_id)
    paths = RoutePaths.of(workspace, x_user_id)

    # Virtual DB-backed JSON files (user profile, automations) are served from
    # the DB, independent of sandbox state. Works whether the workspace is
    # running, stopped, or never started.
    normalized_path = await paths.requested(path)
    virtual = _virtual_file(normalized_path)
    if virtual:
        text_content = await _load_virtual_file(virtual, normalized_path, workspace["user_id"])
        if unlimited:
            content = text_content
            truncated = False
        else:
            lines = text_content.splitlines()
            content = "\n".join(lines[offset : offset + limit])
            truncated = len(lines) > offset + limit
        return {
            "workspace_id": workspace_id,
            "path": normalized_path,
            "offset": offset,
            "limit": limit,
            "content": content,
            "mime": "application/json",
            "truncated": truncated,
            "source": virtual.source,
        }

    async def backup(source: FromBackup) -> dict[str, Any]:
        # The path as asked was judged above; a backup holds no symlink to
        # lead it anywhere else.
        with source.missing_is_away():
            answer = await read_from_backup(
                workspace_id,
                workspace,
                path,
                paths.work_dir,
                paths.previous_dirs,
                offset,
                limit,
                unlimited,
            )
        return {**answer, **source.marks}

    return await files_from(
        workspace_id,
        workspace,
        lambda: _read_live(workspace_id, x_user_id, paths, path, offset, limit, unlimited),
        backup,
        away_ok=backup_ok,
    )


async def _read_live(
    workspace_id: str,
    user_id: str,
    paths: RoutePaths,
    path: str,
    offset: int,
    limit: int,
    unlimited: bool,
) -> dict[str, Any]:
    async with acquire_sandbox_to_change(workspace_id, user_id, reading=True) as (sandbox, workspace):
        paths = paths.at(workspace)
        read = await _read_contained_target(
            sandbox, path, paths.work_dir, paths.previous_dirs
        )
    normalized, raw_bytes = read.canonical, read.content or b""
    # Judged again where a symlink led.
    client_path = await paths.resolved(sandbox, normalized)

    # Check for known binary extensions
    if _is_binary(normalized):
        raise HTTPException(
            status_code=415,
            detail="Cannot read binary file as text. Use GET /files/download instead.",
        )

    decoded = _decode_file_text(raw_bytes)
    if decoded is None:
        raise HTTPException(
            status_code=415,
            detail="File appears to be binary and cannot be read as text. Use GET /files/download instead.",
        )
    text_content = decoded

    vault_secrets = await get_vault_secrets_for_redaction(workspace["user_id"])
    text_content = get_redactor().redact(text_content, vault_secrets=vault_secrets)

    # Apply line range (skip when unlimited=True for edit mode)
    if unlimited:
        content = text_content
        truncated = False
    else:
        lines = text_content.splitlines()
        content = "\n".join(lines[offset : offset + limit])
        truncated = len(lines) > offset + limit

    if is_always_hidden_path(client_path):
        raise HTTPException(status_code=404, detail="File not found")

    mime = resolve_content_type(client_path, default="text/plain")

    record_fs_bytes("read", len(raw_bytes))

    # A save naming a stamp that had not settled is checked by the hash of its
    # text alone, which holds only for text that is the bytes on the machine:
    # redacted or decoded from another charset, it never matches, so such a
    # read names no version until the stamp settles.
    version = None
    if read.stamp is not None and (read.settled or text_content.encode("utf-8") == raw_bytes):
        version = read.stamp.edit_version(settled=read.settled)

    return {
        "workspace_id": workspace_id,
        "path": client_path,
        "offset": offset,
        "limit": limit,
        "content": content,
        "mime": mime,
        "truncated": truncated,
        # Of the bytes on the machine, before redaction: what a save names
        # as the text it edited.
        "version": version,
    }


MAX_WRITE_BYTES = 10 * 1024 * 1024  # 10MB text write limit


class WriteFileRequest(BaseModel):
    content: str = Field(..., description="File content to write.")
    base_version: str | None = Field(
        None,
        max_length=128,
        description=(
            "The `version` /files/read returned for the text this save edits. "
            "Given, the write is refused with 409 `file_changed` when the file "
            "has changed since, checked on the machine in the write itself. "
            "One no read gave is refused with 422 `invalid_base_version`."
        ),
    )
    base_sha256: str | None = Field(
        None,
        pattern=r"^[0-9a-f]{64}$",
        description=(
            "SHA-256 (lowercase hex) of the UTF-8 text /files/read returned. "
            "Given, a file whose version moved but whose bytes still hash to "
            "it (a touch, a rewrite of the same text) takes the save."
        ),
    )


FILE_CHANGED_DETAIL = {
    "code": "file_changed",
    "message": "The file changed since it was read. Read it again before saving.",
}
INVALID_BASE_VERSION_DETAIL = {
    "code": "invalid_base_version",
    "message": "base_version is not a version /files/read returns.",
}


@router.put("/{workspace_id}/files/write")
async def write_workspace_file(
    workspace_id: str,
    x_user_id: CurrentUserId,
    path: str = Query(..., description="File path (virtual or absolute)."),
    body: WriteFileRequest = Body(...),
) -> dict[str, Any]:
    """Write text content to a file in the workspace's sandbox."""

    workspace, _ = await reached_workspace_on_computer(workspace_id, x_user_id)

    if served_from_mirror(workspace.get("status")):
        raise HTTPException(
            status_code=409,
            detail=f"Cannot write files — workspace is {workspace.get('status')}. Wait for it to be running.",
        )

    # Virtual DB-backed files are read-only through this API. Writes happen
    # via their own UI (dashboard widgets, the Automations page) or the agent's
    # CompositeFilesystemBackend route (UserDataBackend, AutomationsBackend),
    # both of which apply schema validation and version checks that this
    # generic write endpoint cannot enforce safely.
    paths = RoutePaths.of(workspace, x_user_id)
    virtual = _virtual_file(await paths.requested(path))
    if virtual:
        raise HTTPException(status_code=400, detail=virtual.read_only)

    content_bytes = body.content.encode("utf-8")
    if len(content_bytes) > MAX_WRITE_BYTES:
        raise HTTPException(status_code=413, detail="File content too large (max 10MB)")

    base_line = None
    if body.base_version is not None:
        base, settled = FileStamp.from_edit_version(body.base_version)
        if base is None:
            # A client's bug, not a concurrent edit: no read gave it.
            raise HTTPException(status_code=422, detail=INVALID_BASE_VERSION_DETAIL)
        # A stamp that had not settled may be shared by a write in the same
        # clock step, and the guard lets a save through on either check, so
        # the text's hash, when sent, is the check alone.
        if settled or body.base_sha256 is None:
            base_line = base.line
    guard = WriteGuard(base_line, body.base_sha256)

    async with acquire_sandbox_to_change(workspace_id, x_user_id) as (sandbox, workspace):
        paths = paths.at(workspace)
        normalized = await contained_target(sandbox, path, paths.work_dir, paths.previous_dirs)
        client_path = await paths.resolved(sandbox, normalized)
        # The write takes this path's write lock, and checks the guard in the
        # script that renames the file into place.
        try:
            line = await sandbox.awrite_file_text_guarded(normalized, body.content, guard)
        except WritePreconditionFailed:
            raise HTTPException(status_code=409, detail=FILE_CHANGED_DETAIL) from None
    if line is None:
        raise HTTPException(status_code=500, detail="Write failed")
    written = FileStamp.from_line(line)

    # Invalidate agent.md cache when user edits agent.md via UI
    if client_path == "agent.md":
        try:
            manager = WorkspaceManager.get_instance()
            # The cache is keyed by machine; the project resolves to one only
            # while this worker is serving it, which is the only time a stamp
            # has a session to land on.
            computer_id = manager._live_session_computer(workspace_id)
            session = manager._cached_session(computer_id) if computer_id else None
            if session:
                # Stamp the writer too, so the agent's runtime-context baseline
                # attributes the next diff to the user rather than to whoever
                # wrote agent.md last from inside a turn.
                session.note_agent_md_write(
                    {
                        "writer": "user",
                        "at": datetime.now(UTC).isoformat(),
                    }
                )
        except Exception:
            pass

    record_fs_bytes("write", len(content_bytes))
    keep_updated_after_change(workspace_id=workspace_id, user_id=x_user_id)

    return {
        "workspace_id": workspace_id,
        "path": client_path,
        "size": len(content_bytes),
        # Just written, so not settled.
        "version": written.edit_version(settled=False) if written is not None else None,
    }


# How long a large download waits for a stream slot before answering 503.
_STREAM_SLOT_WAIT_S = 30
# How long the sandbox has to produce a stream's first chunk.
_STREAM_OPEN_TIMEOUT_S = 60
# How often a large download counts as use of its computer while it streams.
_STREAM_KEEP_ALIVE_S = 60


class _StreamedDownload(StreamingResponse):
    """A download streamed from the sandbox that keeps ``held`` open until sent.

    ``held`` owns the upstream stream, its slot in the stream budget and the
    hold on the workspace's folder, so all three last exactly as long as the
    client is reading, and a client that disconnects closes the upstream read
    with them.
    """

    def __init__(
        self, body: AsyncIterator[bytes], *, held: AsyncExitStack, **kwargs: Any
    ) -> None:
        super().__init__(body, **kwargs)
        self._held = held

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            # Shielded: this close releases the stream slot, and a cancelled
            # one would hold it for the life of the worker.
            with anyio.CancelScope(shield=True):
                await self._held.aclose()


class _FileChangedWhileSending(Exception):
    """The file grew or shrank after its size went out as Content-Length."""


async def _kept_alive(
    body: AsyncIterator[bytes], workspace_id: str, sandbox: Any
) -> AsyncIterator[bytes]:
    """Yield ``body``, counting it as use of the computer about once a minute,
    of the kind any read is (``acquire_sandbox``'s ``reading``).

    A download is no turn and, once open, makes no provider call, so neither
    the idle sweep nor E2B's deadline would see it, and a long one could be
    stopped mid-transfer.
    """
    due = 0.0
    async for chunk in body:
        now = time.monotonic()
        if now >= due:
            due = now + _STREAM_KEEP_ALIVE_S
            try:
                await WorkspaceManager.get_instance().keep_sandbox_alive(
                    workspace_id, sandbox.sandbox_id, runtime=sandbox.runtime, use="warm"
                )
            except Exception as e:
                logger.debug("Download did not count as activity: %s", e)
        yield chunk


async def _exactly(body: AsyncIterator[bytes], size: int) -> AsyncIterator[bytes]:
    """Yield ``body`` only while it matches ``size``.

    A file an agent is still writing can outgrow the size admitted for it.
    Stopping at that size would hand the client a silent prefix, so the send
    fails instead and the client sees a broken download.
    """
    sent = 0
    async for chunk in body:
        sent += len(chunk)
        if sent > size:
            raise _FileChangedWhileSending(f"grew past {size} bytes")
        yield chunk
    if sent != size:
        raise _FileChangedWhileSending(f"ended at {sent} of {size} bytes")


async def _live_range_response(
    sandbox: Any,
    candidate: str,
    paths: RoutePaths,
    ranges: Sequence[tuple[int, int]],
    disposition: str,
) -> Response | None:
    """Ranges of a live file, read in the one exec that checks its containment.

    None for a file that goes whole: one that may be text (a binary name linked
    to a text file, or text under a binary type), and one the sandbox gave no
    version for, whose size alone cannot tell two versions apart. A 416
    carries no validator, so it is decided on the size alone.
    """
    try:
        sliced = await read_contained_sandbox_ranges(
            sandbox,
            candidate,
            work_dir=paths.work_dir,
            byte_ranges=[(first, _range_length(first, last)) for first, last in ranges],
        )
    except FileChangedWhileRead:
        # The file panel tells this apart from an unreachable sandbox by code.
        raise HTTPException(
            status_code=503,
            detail={
                "code": "file_changed",
                "message": "File changed while it was read",
            },
            headers={"Retry-After": "1"},
        ) from None
    if sliced is None:
        raise HTTPException(status_code=404, detail="File not found")
    client_path = await paths.served(sandbox, sliced.canonical)
    filename = client_path.split("/")[-1] if client_path else "download"
    mime = resolve_content_type(filename)
    if is_text_content_type(mime):
        return None
    if sliced.parts is None:
        raise _unsatisfiable(sliced.size)
    if sliced.version is None or _starts_as_text(sliced.head, sliced.size):
        return None
    record_fs_bytes("download", sum(len(content) for _, content in sliced.parts))
    return _ranges_response(
        sliced.parts,
        sliced.size,
        sliced.version,
        filename,
        mime,
        disposition,
    )


async def _warm_range_response(
    paths: RoutePaths,
    workspace_id: str,
    candidate: str,
    ranges: Sequence[tuple[int, int]],
    disposition: str,
) -> tuple[bool, Response | None]:
    """:func:`_live_range_response` through the session this worker already
    holds, without a folder hold, as ``(settled, answer)``.

    An acquisition per slice would hold the folder nearly the whole time a
    reader scrolls, which keeps a rename's settle from ever moving it. So, like
    the URL-only routes, the read goes unheld and its answer stands only if the
    folder ``paths`` names was still this workspace's afterwards. Without a
    warm session, a sandbox that answers, or that folder, ``settled`` is False
    and the request goes through the acquisition.
    """
    workspace = paths.workspace
    sandbox = warm_sandbox(workspace, workspace_id)
    if sandbox is None or not sandbox.validate_path(candidate):
        return False, None
    try:
        answer = await _live_range_response(sandbox, candidate, paths, ranges, disposition)
    except RuntimeError as e:
        logger.info(
            f"Warm ranged read failed for workspace {workspace_id}; "
            f"acquiring instead: {single_line(str(e))}"
        )
        return False, None
    except HTTPException as e:
        # A workspace moving to another computer keeps its folder's name while
        # the folder is set aside, so a file missing here may only be away for
        # the move, which the acquisition answers as a 503 to retry.
        if e.status_code != 404 and await folder_unmoved(
            workspace_id, workspace.get("dir_name")
        ):
            raise
        return False, None
    if not await folder_unmoved(workspace_id, workspace.get("dir_name")):
        return False, None
    return True, answer


@router.get("/{workspace_id}/files/download")
async def download_workspace_file(
    workspace_id: str,
    x_user_id: CurrentUserId,
    request: Request,
    path: str = Query(..., description="File path (virtual or absolute)."),
    attachment: bool = Query(
        False, description="Ask the browser to save the file rather than show it."
    ),
    slices: Annotated[str | None, Query(description=SLICES_DESCRIPTION)] = None,
    backup_ok: BackupOk = False,
) -> Response:
    """Download raw bytes from the workspace's sandbox, or from DB if stopped or its machine is away."""
    disposition = "attachment" if attachment else "inline"
    byte_range = requested_byte_range(request.headers)
    ranges = requested_slices(slices, byte_range) or (byte_range and [byte_range])

    workspace, _ = await reached_workspace_on_computer(workspace_id, x_user_id)
    paths = RoutePaths.of(workspace, x_user_id)

    # Virtual files come from the DB, as in /files/read: on the sandbox their
    # folder links out to the file mount, and the stored copy has no row for them.
    normalized_path = await paths.requested(path)
    virtual = _virtual_file(normalized_path)
    if virtual:
        text = await _load_virtual_file(virtual, normalized_path, workspace["user_id"])
        filename = normalized_path.rsplit("/", 1)[-1]
        return _build_download_response(
            text.encode(), filename, "application/json", request, disposition
        )

    async def live() -> Response:
        # Local, so a backup taking over after this still serves the range.
        live_ranges = ranges
        if live_ranges is not None:
            candidate = contained_absolute_path(path, paths.work_dir, paths.previous_dirs)
            if candidate is not None and not is_text_content_type(
                resolve_content_type(candidate.rsplit("/", 1)[-1])
            ):
                settled, ranged = await _warm_range_response(
                    paths, workspace_id, candidate, live_ranges, disposition
                )
                if ranged is not None:
                    return ranged
                if settled:
                    # The file goes whole, which another ranged read would only
                    # find again.
                    live_ranges = None
        return await _download_live(
            workspace_id, x_user_id, request, paths, path, live_ranges, disposition
        )

    async def backup(source: FromBackup) -> Response:
        # The path as asked was judged above; a backup holds no symlink to
        # lead it anywhere else.
        with source.missing_is_away():
            answer = await download_from_backup(
                workspace_id, workspace, path, paths.work_dir, paths.previous_dirs,
                ranges, request, disposition,
            )
        # Bytes have no field for the marks a read carries, so a viewer is
        # told by header that these are the backup's, for a machine away.
        if source.unreachable is not None:
            answer.headers[COMPUTER_UNREACHABLE_HEADER] = source.unreachable
        return answer

    return await files_from(workspace_id, workspace, live, backup, away_ok=backup_ok)


# One entity-tag of an If-None-Match list: quoted, so a comma inside one is
# part of it rather than the start of the next.
_ENTITY_TAG = re.compile(r'(?:W/)?"([^"]*)"')


def _held_stamps(if_none_match: str | None) -> list[FileStamp]:
    """The stamps of the ETags a browser asking again says it holds."""
    stamps = (FileStamp.from_etag(tag) for tag in _ENTITY_TAG.findall(if_none_match or ""))
    return [stamp for stamp in stamps if stamp is not None]


async def _download_live(
    workspace_id: str,
    user_id: str,
    request: Request,
    paths: RoutePaths,
    path: str,
    ranges: Sequence[tuple[int, int]] | None,
    disposition: str,
) -> Response:
    async with AsyncExitStack() as folder:
        # A streamed file is read by path chunk after chunk, so its hold goes
        # with the response; a settle moving the folder between two chunks
        # would end the download.
        sandbox, workspace = await folder.enter_async_context(
            acquire_sandbox_to_change(workspace_id, user_id, reading=True)
        )
        paths = paths.at(workspace)
        work_dir = paths.work_dir

        candidate = contained_absolute_path(path, work_dir, paths.previous_dirs)
        if candidate is None or not sandbox.validate_path(candidate):
            raise HTTPException(status_code=404, detail="File not found")
        if ranges is not None and not is_text_content_type(
            resolve_content_type(candidate.rsplit("/", 1)[-1])
        ):
            ranged = await _live_range_response(
                sandbox, candidate, paths, ranges, disposition
            )
            if ranged is not None:
                return ranged
        # A browser asking again names the version it holds, and a file still
        # at it is answered without a byte of it read or sent.
        if_none_match = request.headers.get("if-none-match")
        try:
            read = await read_contained_sandbox_file_versioned(
                sandbox, candidate, work_dir=work_dir, unless=_held_stamps(if_none_match)
            )
            too_large = None
        except FileTooLargeToServe as e:
            read, too_large = None, e
        if read is None and too_large is None:
            raise HTTPException(status_code=404, detail="File not found")
        normalized = too_large.canonical if too_large is not None else read.canonical
        content = (read.content if read is not None else None) or b""
        client_path = await paths.served(sandbox, normalized)

        filename = client_path.split("/")[-1] if client_path else "download"
        mime = resolve_content_type(filename)

        if read is not None and read.content is None:
            return Response(
                status_code=304,
                headers={
                    "Content-Disposition": content_disposition(
                        filename, disposition=disposition
                    ),
                    # Its stamps matched one of ours, aged before it went out.
                    "ETag": f'"{read.version}"'
                    if read.version
                    else (if_none_match or ""),
                    "Cache-Control": "private, no-cache",
                    **INERT_FILE_HEADERS,
                },
            )

        if too_large is not None:
            return await _stream_large_file(
                workspace_id, sandbox, too_large, filename, mime, disposition, folder=folder
            )

        # Redacted bytes are not the file's, so only the file's own go out
        # under its version.
        version = read.version if read is not None else None
        if is_text_content_type(mime) or is_utf8(content):
            vault_secrets = await get_vault_secrets_for_redaction(workspace["user_id"])
            content = get_redactor().redact_bytes(content, vault_secrets=vault_secrets)
            version = None

        record_fs_bytes("download", len(content))

        return _build_download_response(
            content,
            filename,
            mime,
            request,
            disposition,
            etag=version,
        )


async def _stream_large_file(
    workspace_id: str,
    sandbox: Any,
    too_large: FileTooLargeToServe,
    filename: str,
    mime: str,
    disposition: str,
    *,
    folder: AsyncExitStack,
) -> Response:
    """Stream a file past the exec read's limit straight from the sandbox.

    Any file the store cannot carry lands here: every file without a store,
    one past what a relay export can hold, or one whose export failed.
    Streaming keeps a worker's memory flat at any size. Like the signed link,
    the body skips secret redaction: it is the owner's own file, and
    redaction needs it whole. ``folder`` holds the workspace's folder, and is
    released last, after the upstream read closes.
    """
    async with AsyncExitStack() as held:
        await held.enter_async_context(folder.pop_all())
        try:
            async with asyncio.timeout(_STREAM_SLOT_WAIT_S):
                await held.enter_async_context(
                    streamed_download_budget().hold(STREAM_CHUNK_BYTES)
                )
        except TimeoutError:
            # Slow readers can hold every slot for as long as they like, so a
            # queued download gives up rather than hang behind them.
            raise HTTPException(
                status_code=503,
                detail="Too many downloads in progress; try again shortly",
                headers={"Retry-After": str(_STREAM_SLOT_WAIT_S)},
            ) from None
        try:
            # Short, apart from the provider's hour-long read: a sandbox that
            # accepts the request and never answers would hold a slot for it.
            async with asyncio.timeout(_STREAM_OPEN_TIMEOUT_S):
                stream = await sandbox.astream_file_bytes(too_large.canonical)
        except TimeoutError:
            raise HTTPException(
                status_code=504, detail="The sandbox did not start sending the file"
            ) from None
        if stream is None:
            raise HTTPException(status_code=404, detail="File not found")
        held.push_async_callback(stream.aclose)
        record_fs_bytes("download", too_large.size)
        return _StreamedDownload(
            _kept_alive(_exactly(stream, too_large.size), workspace_id, sandbox),
            held=held.pop_all(),
            media_type=mime,
            headers={
                "Content-Disposition": content_disposition(
                    filename, disposition=disposition
                ),
                "Content-Length": str(too_large.size),
                "Cache-Control": "private, no-cache",
                **INERT_FILE_HEADERS,
            },
        )


@router.get("/{workspace_id}/files/download-url")
async def workspace_file_download_url(
    workspace_id: str,
    x_user_id: CurrentUserId,
    path: str = Query(..., description="File path (virtual or absolute)."),
    backup_ok: BackupOk = False,
) -> dict[str, str | None]:
    """A short-lived store link for saving a file, or ``url: null`` to use /files/download.

    A bearer token cannot ride a browser navigation, so the download is two
    steps: this owner-checked call, then a plain GET the browser streams to
    disk. The link skips secret redaction: it is the owner's own file, and
    redacting would mean carrying the bytes through this process.
    """
    workspace, _ = await reached_workspace_on_computer(workspace_id, x_user_id)
    paths = RoutePaths.of(workspace, x_user_id)

    # A virtual file is rendered from its rows when downloaded, so there is no
    # stored object to link to.
    normalized_path = await paths.requested(path)
    if _virtual_file(normalized_path):
        return {"url": None}

    async def live() -> dict[str, str | None]:
        # Held through the export too, which reads the file by path.
        async with acquire_sandbox_to_change(workspace_id, x_user_id, reading=True) as (sandbox, held):
            live_paths = paths.at(held)
            try:
                canonical = await contained_target(
                    sandbox, path, live_paths.work_dir, live_paths.previous_dirs
                )
            except HTTPException:
                # This check is the project folder's; reads also admit shared tiers
                # outside it. /files/download applies the read policy and refuses the
                # rest itself, so it decides, and no answer here says which it was.
                return {"url": None}
            await live_paths.served(sandbox, canonical)
            rel_path = canonical[len(live_paths.work_dir.rstrip("/")) + 1 :]
            try:
                url = await live_download_link(
                    held, sandbox, rel_path, layout=live_paths.layout
                )
            except FileNotFoundError:
                raise HTTPException(status_code=404, detail="File not found") from None
        return {"url": url}

    async def backup(source: FromBackup) -> dict[str, str | None]:
        # No link for a file the backup lacks: /files/download then says
        # what the machine's failure is. The answer says it is the backup's
        # either way, since a download the browser makes itself never sees
        # /files/download's header. The path as asked was judged above.
        url = await backup_download_link(
            workspace, path, paths.work_dir, paths.previous_dirs
        )
        return {"url": url, **source.marks}

    return await files_from(workspace_id, workspace, live, backup, away_ok=backup_ok)


@router.post("/{workspace_id}/files/upload")
async def upload_workspace_file(
    workspace_id: str,
    x_user_id: CurrentUserId,
    path: str | None = Query(
        None,
        description="Destination path (virtual or absolute). Defaults to filename.",
    ),
    file: UploadFile = File(...),
) -> dict[str, Any]:
    """Upload a file to the workspace's live sandbox."""

    workspace, _ = await reached_workspace_on_computer(workspace_id, x_user_id)

    if served_from_mirror(workspace.get("status")):
        raise not_running_for_upload(workspace)

    async with acquire_sandbox_to_change(workspace_id, x_user_id, "upload") as (sandbox, workspace):
        paths = RoutePaths.of(workspace, x_user_id)
        dest = path or file.filename
        if not dest:
            raise HTTPException(status_code=400, detail="Destination path is required")
        # The same refusal as write: an upload would land a sandbox file the
        # virtual route shadows, so it would read as saved and change nothing.
        virtual = _virtual_file(await paths.requested(dest))
        if virtual:
            raise HTTPException(status_code=400, detail=virtual.read_only)
        normalized = await contained_target(sandbox, dest, paths.work_dir, paths.previous_dirs)
        client_path = await paths.resolved(sandbox, normalized)

        # Accept only what the next backup could actually store. This route
        # buffers the body, so its own ceiling applies too, and whichever is
        # tighter wins; taking the relay ceiling alone would accept an upload that
        # a deployment writing bytes inline then drops on the next sync.
        scan_cap = scan_cap_bytes(sandbox, blobs_on=is_storage_enabled())
        upload_cap = (
            MAX_UPLOAD_BYTES if scan_cap is None else min(MAX_UPLOAD_BYTES, scan_cap)
        )
        if file.size is not None and file.size > upload_cap:
            await read_capped(file, upload_cap)  # raises the 413 before queueing

        # The cap bounds one request; the budget bounds how many this worker
        # holds at once, the way the relay bounds its own.
        async with held_bytes_budget().hold(file.size):
            content = await read_capped(file, upload_cap)
            # ``aupload_file_bytes`` takes this path's write lock for the write itself.
            ok = await sandbox.aupload_file_bytes(normalized, content)
    if not ok:
        raise HTTPException(status_code=500, detail="Upload failed")

    record_fs_bytes("upload", len(content))
    keep_updated_after_change(workspace_id=workspace_id, user_id=x_user_id)
    return {
        "workspace_id": workspace_id,
        "path": client_path,
        "size": len(content),
        "filename": file.filename,
    }


async def _computer_backs_up_files(workspace: dict[str, Any] | None) -> bool:
    """The switch of the computer the workspace is on; on where it has none."""
    computer_id = (workspace or {}).get("computer_id")
    if not computer_id:
        return True
    computer = await get_computer(str(computer_id))
    return (computer or {}).get("files_backup", True) is not False


_RESTORE_OFFER_STANDS = (
    "This workspace's folder is missing on its computer. Restore it "
    "from the backup or keep it as it is first."
)


_BACKUP_FAILED: dict[BackupFailure, str] = {
    "result_too_large": (
        "The backup could not finish: this folder has too many files to list in one pass."
    ),
    "unreachable": "The backup could not finish: the computer did not answer.",
    "failed": "The backup could not finish. Try again in a moment.",
}


@router.post("/{workspace_id}/files/backup")
async def backup_workspace_files(
    workspace_id: str,
    x_user_id: CurrentUserId,
) -> dict[str, Any]:
    """Backup workspace files from sandbox to DB for offline access."""

    workspace, _ = await reached_workspace_on_computer(workspace_id, x_user_id)

    if served_from_mirror(workspace.get("status")):
        raise HTTPException(
            status_code=409,
            detail=f"Cannot backup files — workspace is {workspace.get('status')}.",
        )
    if workspace.get("files_restore_offered_at"):
        raise HTTPException(status_code=409, detail=_RESTORE_OFFER_STANDS)
    if not await _computer_backs_up_files(workspace):
        raise HTTPException(
            status_code=409, detail="File backup is off for this computer."
        )

    # Held like a file change: a folder moved mid-scan reads as missing, and
    # the sync reports that as a clean pass.
    async with acquire_sandbox_to_change(workspace_id, x_user_id) as (sandbox, workspace):
        try:
            result = await FilePersistenceService.sync_to_db(
                workspace_id, sandbox, layout=owner_layout(workspace)
            )
        except RuntimeError as e:
            # Same answer as every other producer: the file panel keys its error
            # card off the 503's detail, so a fourth variant here would render a
            # different card for the same condition.
            logger.warning(
                f"Sandbox unreachable syncing {workspace_id}: {single_line(str(e))}"
            )
            raise sandbox_failure_http(e) from None
        except TransferRuntimeError as e:
            # The machine answered but the transfer runtime failed; the pass
            # already recorded the failure on the workspace, under this code.
            code = backup_failure_code(e)
            logger.warning(f"Backup of {workspace_id} failed ({code}): {single_line(str(e))}")
            raise HTTPException(status_code=502, detail=_BACKUP_FAILED[code]) from None
    if result.held:
        # The pass found the folder gone and offered its restore instead.
        raise HTTPException(status_code=409, detail=_RESTORE_OFFER_STANDS)
    hidden = await RoutePaths.of(workspace, x_user_id).hidden(f.path for f in result.unsaved)
    unsaved = [f for f in result.unsaved if f.path not in hidden]
    return {
        "workspace_id": workspace_id,
        "synced": result.synced,
        "skipped": result.skipped,
        "deleted": result.deleted,
        "errors": result.errors,
        "oversized": result.oversized,
        "total_size": result.total_size,
        "max_file_bytes": result.max_file_bytes,
        "unsaved": [asdict(f) for f in unsaved[:_UNSAVED_LISTED]],
        "unsaved_count": len(unsaved),
    }


@router.get("/{workspace_id}/files/backup-status")
async def get_backup_status(
    workspace_id: str,
    x_user_id: CurrentUserId,
) -> dict[str, Any]:
    """Get backup status: compare sandbox files against DB to show what's
    backed up, modified, or untracked.

    ``files_restore_incomplete`` rides along on every branch: a file this
    status reports as backed up can still be absent from the folder after a
    restore that could not recover it, and without the flag that reads as an
    ordinary missing file.
    """

    workspace = await db_get_workspace(workspace_id)
    await workspace_access(workspace, x_user_id)
    restore_incomplete = bool((workspace or {}).get("files_restore_incomplete"))
    # Ride along like the flag: off, nothing reported unsaved will be saved,
    # and with an offer standing nothing is saved until the owner chooses.
    choice = {
        "files_restore_incomplete": restore_incomplete,
        "files_backup": await _computer_backs_up_files(workspace),
        "files_restore_offered_at": (workspace or {}).get("files_restore_offered_at"),
    }

    empty = {
        "workspace_id": workspace_id,
        "backed_up": [],
        "modified": [],
        "untracked": [],
        "total_backed_up_size": 0,
        **choice,
    }

    if is_unbound(workspace):
        return empty

    from src.server.database.workspace_file import (
        get_file_metadata_for_sync,
        get_workspace_total_size,
    )

    # With the computer's backup off nothing is saved, so no file has a state
    # to show, and the walk would only cross the owner's link for it.
    if not choice["files_backup"]:
        return {**empty, "total_backed_up_size": await get_workspace_total_size(workspace_id)}

    # The sync metadata carries directory and symlink rows too; this status
    # is about files, and the running branch below only ever sees files.
    db_meta = {
        path: meta
        for path, meta in (await get_file_metadata_for_sync(workspace_id)).items()
        if meta.get("kind", "file") == "file"
    }

    paths = RoutePaths.of(workspace, x_user_id)

    # If sandbox is stopped, everything in DB is "backed_up", nothing else
    if served_from_mirror(workspace.get("status")):
        total_size = await get_workspace_total_size(workspace_id)
        return {
            "workspace_id": workspace_id,
            "backed_up": await paths.visible(list(db_meta.keys())),
            "modified": [],
            "untracked": [],
            "total_backed_up_size": total_size,
            **choice,
        }

    # Sandbox is running: compare sandbox files against DB. Not ready, folder
    # moving or a failed scan all return DB-only info.
    try:
        async with acquire_sandbox_to_change(workspace_id, x_user_id, reading=True) as (sandbox, workspace):
            sandbox_meta = await FilePersistenceService.list_sandbox_files(
                sandbox, layout=owner_layout(workspace)
            )
    except Exception:
        total_size = await get_workspace_total_size(workspace_id)
        return {
            "workspace_id": workspace_id,
            "backed_up": await paths.visible(list(db_meta.keys())),
            "modified": [],
            "untracked": [],
            "total_backed_up_size": total_size,
            **choice,
        }

    backed_up: list[str] = []
    modified: list[str] = []
    untracked: list[str] = []

    for virtual_path, info in sandbox_meta.items():
        db_entry = db_meta.get(virtual_path)
        if db_entry is None:
            untracked.append(virtual_path)
        else:
            size_match = db_entry["file_size"] == info["file_size"]
            mtime_match = (
                db_entry["mtime_epoch"] is not None
                and info["mtime"] > 0
                and abs(db_entry["mtime_epoch"] - info["mtime"]) < 1.0
            )
            if size_match and mtime_match:
                backed_up.append(virtual_path)
            else:
                modified.append(virtual_path)

    total_size = await get_workspace_total_size(workspace_id)
    hidden = await paths.hidden((*backed_up, *modified, *untracked))

    return {
        "workspace_id": workspace_id,
        "backed_up": [p for p in backed_up if p not in hidden],
        "modified": [p for p in modified if p not in hidden],
        "untracked": [p for p in untracked if p not in hidden],
        "total_backed_up_size": total_size,
        **choice,
    }


class DeleteFilesRequest(BaseModel):
    paths: list[str] = Field(..., min_length=1, max_length=100)


@router.delete("/{workspace_id}/files")
async def delete_workspace_files(
    workspace_id: str,
    x_user_id: CurrentUserId,
    body: DeleteFilesRequest = Body(...),
) -> dict[str, Any]:
    """Delete one or more files from the workspace's live sandbox."""

    workspace, _ = await reached_workspace_on_computer(workspace_id, x_user_id)

    if served_from_mirror(workspace.get("status")):
        raise HTTPException(
            status_code=409,
            detail=f"Cannot delete files — workspace is {workspace.get('status')}. Wait for it to be running.",
        )

    async with acquire_sandbox_to_change(workspace_id, x_user_id) as (sandbox, workspace):
        paths = RoutePaths.of(workspace, x_user_id)
        work_dir = paths.work_dir

        errors: list[dict[str, str]] = []
        valid_paths: list[tuple[str, str]] = []  # (normalized, client_path)

        # One probe for the whole batch. This route takes up to a hundred paths,
        # and a probe apiece is a hundred sandbox round trips for one click.
        probe_slot: dict[int, int] = {}
        candidates: list[str] = []
        undeletable: dict[int, str] = {}
        for index, path in enumerate(body.paths):
            candidate = contained_absolute_path(path, work_dir, paths.previous_dirs)
            if candidate is None or not sandbox.validate_path(candidate):
                continue
            # A server-held file is refused for what it is, before the probe:
            # with the file mount down its link resolves to nothing, and the
            # file the panel lists would read as not found.
            virtual = _virtual_file(to_client_path(sandbox, candidate, work_dir))
            if virtual:
                undeletable[index] = virtual.undeletable
                continue
            probe_slot[index] = len(candidates)
            candidates.append(candidate)
        canonicals = await contained_sandbox_paths(sandbox, candidates, work_dir=work_dir)
        # As asked and as resolved, judged in one read for the batch.
        hidden = await paths.hidden(
            to_client_path(sandbox, p, work_dir)
            for p in (*candidates, *(c for c in canonicals if c))
        )

        for index, path in enumerate(body.paths):
            if index in undeletable:
                errors.append({"path": path, "detail": undeletable[index]})
                continue
            slot = probe_slot.get(index)
            normalized = canonicals[slot] if slot is not None else None
            if normalized is None:
                errors.append({"path": path, "detail": "File not found"})
                continue

            addressed = candidates[slot]
            client_path = to_client_path(sandbox, addressed, work_dir)
            if (
                client_path in hidden
                or to_client_path(sandbox, normalized, work_dir) in hidden
            ):
                errors.append({"path": path, "detail": "File not found"})
                continue
            if _is_system_path(client_path):
                errors.append({"path": path, "detail": "Cannot delete system files"})
                continue

            # The canonical path proves the request stays inside this project. The
            # object to unlink is still the addressed path: using the canonical
            # target here would follow a symlink and delete the file behind it.
            valid_paths.append((addressed, client_path))

        deleted: list[str] = []
        if valid_paths:
            # ``rm -f`` through the shell bypasses the write path, so it has to take
            # the same per-path locks an upload takes or it can land between another
            # writer's read and write. Acquired in sorted order, and only ever in
            # that order, so two batches that overlap cannot deadlock on each other.
            async with AsyncExitStack() as locks:
                for normalized, _ in sorted(valid_paths):
                    await locks.enter_async_context(sandbox.path_write_lock(normalized))

                rm_args = " ".join(shlex.quote(p) for p, _ in valid_paths)
                result = await sandbox.execute_bash_command(f"rm -f {rm_args}")
                if result.get("success"):
                    deleted = [cp for _, cp in valid_paths]
                else:
                    # Batch failed: fall back to per-file delete
                    for normalized, client_path in valid_paths:
                        r = await sandbox.execute_bash_command(
                            f"rm -f {shlex.quote(normalized)}"
                        )
                        if r.get("success"):
                            deleted.append(client_path)
                        else:
                            errors.append(
                                {
                                    "path": client_path,
                                    "detail": r.get("stderr", "Delete failed"),
                                }
                            )

    if deleted:
        keep_updated_after_change(workspace_id=workspace_id, user_id=x_user_id)
    return {"deleted": deleted, "errors": errors}
