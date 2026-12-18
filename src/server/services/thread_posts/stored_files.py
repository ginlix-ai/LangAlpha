"""Files the server itself puts on a group chat's posts: a copy of a shared
workspace's file a member comments on, and a bot's deliverables.

Each is read from its workspace by the rules the file routes serve by: a
path folded into the folder and judged where it lands (no escape, no file
always hidden, no virtual file, no private thread's folder), its text
through the redaction of saved secrets a download applies, since everyone
in the chat opens it. A workspace's copy reads the computer when this
worker holds it warm, else the stored copy, so it works with the computer
off; a bot's reads its own live computer, whose turn is running.

The bytes are stored before the post's transaction (:func:`store`): an
object in the store, or with no object storage the bytes the post's row
takes into Postgres. A post refused after that deletes what was stored
(:func:`discard`); one whose commit's answer is lost keeps it. Nothing here
holds a transaction open.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import posixpath
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, Optional

from fastapi import HTTPException

from src.server.agent_files.routes import route_for
from src.server.database import thread_post_files as files_db
from src.server.database.blob_keys import attachment_key
from src.server.database.thread_posts import NewFile
from src.server.models.chat_attachment import declared_type, served_type
from src.server.services.artifacts.reader import NotInStoredCopy, ReadMode, snapshot_reader
from src.server.services.persistence.transfer import held_bytes_budget
from src.server.services.served_paths import is_always_hidden_path, is_text_content_type, is_utf8
from src.server.services.store_multipart import STORE_UNREACHABLE, StoreUnreachable
from src.server.services.thread_folders import ThreadFolderGate
from src.server.services.workspace_file_containment import (
    FileTooLargeToServe,
    contained_relative_path,
)
from src.server.services.workspace_files import reached_workspace_on_computer
from src.server.utils.secret_redactor import get_redactor, get_vault_secrets_for_redaction
from src.utils.mime import resolve_content_type
from src.utils.storage import delete_object, get_bytes, is_storage_enabled, upload_bytes

logger = logging.getLogger(__name__)

_MB = 1024 * 1024
#: The largest workspace file a message carries a copy of, which also fits
#: the most Postgres holds of one file where there is no object storage.
COPY_MAX_BYTES = 50 * _MB
#: What a bot's post carries, the limits messaging apps take.
BOT_FILE_MAX_BYTES = 20 * _MB
BOT_FILES_MAX_BYTES = 50 * _MB


@dataclass(frozen=True)
class ReadFile:
    #: The path in the workspace's folder, as the file routes give it.
    path: str
    name: str
    mime_type: str
    content: bytes


#: Why a file could not be read: not there (or not one to serve), past its
#: limit, or the workspace's files could not be read now.
Unread = Literal["missing", "too_large", "unavailable"]


class NotRead(Exception):
    """The file at ``path`` (as asked) may not go, for ``why``."""

    def __init__(self, path: str, why: Unread, size: int = 0) -> None:
        super().__init__(path, why)
        self.path = path
        self.why: Unread = why
        self.size = size


async def _redacted(content: bytes, name: str, owner_id: str) -> bytes:
    """The bytes as a download of the file gives them."""
    if is_text_content_type(resolve_content_type(name)) or is_utf8(content):
        secrets = await get_vault_secrets_for_redaction(owner_id)
        return get_redactor().redact_bytes(content, vault_secrets=secrets)
    return content


async def _read(
    workspace: dict[str, Any],
    caller: str,
    paths: Sequence[str],
    mode: ReadMode,
    *,
    each_max: int,
    total_max: Optional[int] = None,
) -> list[ReadFile]:
    """``paths`` read from the workspace's folder for ``caller``, all of
    them or :class:`NotRead` for the first that may not go."""
    gate = ThreadFolderGate.of(workspace, caller)
    async with snapshot_reader(workspace, caller, mode) as reader:
        asked: list[tuple[str, Optional[str]]] = [
            (p, contained_relative_path(p, reader.work_dir, reader.previous_dirs)) for p in paths
        ]
        named = [a for _, a in asked if a and not _refused(a)]
        hidden = await gate.hidden(named)
        try:
            found = await reader.files.stat([a for a in named if a not in hidden])
        except NotInStoredCopy as e:
            raise NotRead(e.path, "missing") from None
        landed = [client for client, _ in found.values()]
        hidden |= await gate.hidden(landed)
        total = 0
        for path, a in asked:
            hit = found.get(a) if a else None
            if hit is None or _refused(hit[0]) or hit[0] in hidden:
                raise NotRead(path, "missing")
            size = hit[1]
            total += size
            if size > each_max:
                raise NotRead(path, "too_large", size)
            if total_max is not None and total > total_max:
                raise NotRead(path, "too_large", total)
        async with held_bytes_budget().hold(total):
            out = []
            for path, a in asked:
                assert a is not None
                try:
                    content = await reader.files.read(a)
                except FileTooLargeToServe as e:
                    raise NotRead(path, "too_large", e.size) from None
                except NotInStoredCopy:
                    content = None
                if content is None:
                    raise NotRead(path, "missing")
                if len(content) > each_max:
                    raise NotRead(path, "too_large", len(content))
                client = found[a][0]
                name = posixpath.basename(client) or "file"
                out.append(
                    ReadFile(
                        path=client,
                        name=name,
                        mime_type=declared_type(resolve_content_type(name), name),
                        content=await _redacted(content, name, str(workspace["user_id"])),
                    )
                )
    return out


def _refused(path: str) -> bool:
    """A path no file route serves: always hidden, or a virtual file whose
    rows are its owner's alone."""
    return is_always_hidden_path(path) or route_for(path) is not None


async def workspace_copy(caller: str, workspace_id: str, path: str) -> ReadFile:
    """The file at ``path`` in a shared workspace's folder the caller
    reaches, for a message to carry a copy of: 404 ``workspace_file_not_found``
    or 413 ``file_too_large`` with a message a person can act on, 503 when
    the files cannot be read now."""
    workspace, _ = await reached_workspace_on_computer(workspace_id, caller)
    try:
        (found,) = await _read(
            workspace, caller, [path], ReadMode.WARM_OR_STORED, each_max=COPY_MAX_BYTES
        )
    except NotRead as e:
        if e.why == "too_large":
            raise HTTPException(
                status_code=413,
                detail={
                    "type": "file_too_large",
                    "message": f"That file is larger than a message carries "
                    f"({COPY_MAX_BYTES // _MB} MB). Comment on a smaller file.",
                },
            ) from None
        raise HTTPException(
            status_code=404,
            detail={
                "type": "workspace_file_not_found",
                "message": "That file is not in this workspace's folder any more. "
                "Open the folder again.",
            },
        ) from None
    return found


async def bot_files(owner_id: str, workspace_id: str, paths: Sequence[str]) -> list[ReadFile]:
    """A bot's files at ``paths`` in its own workspace, read from its
    computer, within :data:`BOT_FILE_MAX_BYTES` each and
    :data:`BOT_FILES_MAX_BYTES` together; :class:`NotRead` for the first
    that may not go, ``unavailable`` when the computer cannot be read."""
    try:
        workspace, _ = await reached_workspace_on_computer(workspace_id, owner_id)
        return await _read(
            workspace, owner_id, paths, ReadMode.OWNER,
            each_max=BOT_FILE_MAX_BYTES, total_max=BOT_FILES_MAX_BYTES,
        )
    except NotRead:
        raise
    except HTTPException as e:
        logger.info("[thread_posts] bot files in %s not read: %s", workspace_id, e.detail)
        raise NotRead(paths[0] if paths else "", "unavailable") from None


async def store(files: Sequence[ReadFile], *, bots: bool = False) -> list[NewFile]:
    """``files`` stored for a post, each under a new id: an object in the
    store, or the bytes for Postgres where there is none. A bot's keep their
    paths on its computer; the rest came from the chat's own workspace, so
    they are in its folder already. Raises ``StoreUnreachable`` once what it stored is deleted."""
    stored: list[NewFile] = []
    for f in files:
        file_id = str(uuid.uuid4())
        new = NewFile(
            file_id=file_id,
            name=f.name,
            mime_type=f.mime_type,
            size=len(f.content),
            source_path=f.path if bots else None,
            workspace_path=None if bots else f.path,
        )
        if not is_storage_enabled():
            stored.append(_with(new, content=f.content))
            continue
        key = attachment_key(file_id, f.name)
        ok = await asyncio.to_thread(
            upload_bytes, key, f.content, content_type=served_type(f.mime_type),
            max_size=len(f.content),
        )
        if not ok:
            await discard(stored)
            raise StoreUnreachable
        stored.append(_with(new, object_key=key))
    return stored


async def read_bytes(row: Mapping[str, Any]) -> Optional[bytes]:
    """A post's file's bytes, wherever they are held; None when Postgres
    holds none for it or the store does not answer."""
    if row["has_content"]:
        return await files_db.file_content(row["file_id"])
    return await asyncio.to_thread(get_bytes, row["object_key"])


async def read_whole(row: Mapping[str, Any]) -> bytes:
    """:func:`read_bytes`, or 503 when the store does not answer, 404 when
    the bytes are gone."""
    content = await read_bytes(row)
    if content is not None:
        return content
    if not row["has_content"]:
        raise HTTPException(status_code=503, detail=STORE_UNREACHABLE)
    raise HTTPException(
        status_code=404,
        detail={"type": "file_not_found", "message": "That message has no such file."},
    )


def _with(new: NewFile, **changes: Any) -> NewFile:
    return dataclasses.replace(new, **changes)


async def discard(files: Sequence[NewFile]) -> None:
    """Delete the store objects of files no post took."""
    for f in files:
        if not f.object_key:
            continue
        try:
            await asyncio.to_thread(delete_object, f.object_key)
        except Exception:
            logger.warning("[thread_posts] could not delete %s", f.object_key, exc_info=True)
