"""Files the server itself puts on a group chat's posts: a copy of a shared
workspace's file a member comments on, and a bot's deliverables.

Each is read from its workspace by the rules the file routes serve by
(``file_copies``), its text redacted, since everyone in the chat opens it. A
workspace's copy reads the computer when this worker holds it warm, else the
stored copy, so it works with the computer off; a bot's reads its own live
computer, whose turn is running.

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
import uuid
from collections.abc import Mapping, Sequence
from typing import Any, Optional

from fastapi import HTTPException

from src.server.database import thread_post_files as files_db
from src.server.database.blob_keys import attachment_key
from src.server.database.thread_posts import NewFile
from src.server.models.chat_attachment import served_type
from src.server.services.artifacts.reader import ReadMode
from src.server.services.file_copies import NotRead, ReadFile, read_workspace
from src.server.services.store_multipart import STORE_UNREACHABLE, StoreUnreachable
from src.server.services.workspace_files import reached_workspace_on_computer
from src.utils.storage import delete_object, get_bytes, is_storage_enabled, upload_bytes

logger = logging.getLogger(__name__)

_MB = 1024 * 1024
#: The largest workspace file a message carries a copy of, which also fits
#: the most Postgres holds of one file where there is no object storage.
COPY_MAX_BYTES = 50 * _MB
#: What a bot's post carries, the limits messaging apps take.
BOT_FILE_MAX_BYTES = 20 * _MB
BOT_FILES_MAX_BYTES = 50 * _MB


async def workspace_copy(caller: str, workspace_id: str, path: str) -> ReadFile:
    """The file at ``path`` in a shared workspace's folder the caller
    reaches, for a message to carry a copy of: 404 ``workspace_file_not_found``
    or 413 ``file_too_large`` with a message a person can act on, 503 when
    the files cannot be read now."""
    workspace, _ = await reached_workspace_on_computer(workspace_id, caller)
    try:
        (found,) = await read_workspace(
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
        return await read_workspace(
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
