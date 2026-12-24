"""The files on a group chat's posts, opened by whoever reaches the chat.

A file is its post's (``thread_post_files``), never a workspace's, so it
opens with the shared computer off. Its bytes are a store object, handed
out as a short-lived signed address, or, on a deployment without object
storage, a Postgres column this process serves. A teammate uploaded them,
so a type a browser could run (HTML, SVG, script) always goes as a
download, and nothing is served on the app's origin but inert bytes. The
app's panel reads them through this server whichever place holds them
(:func:`stream`), since a signed store address is another origin. A
page (HTML) also opens as text with the page bridge in it, for the app's
sandboxed frame, as a Drive page does (:func:`page`).

The server puts a copy of each in the chat's shared workspace
(``placing``), which a member can ask for at once (:func:`save`), and a file
is read with every comment on a place in it (:func:`spots`).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from collections.abc import AsyncIterator
from typing import Any, NoReturn, Optional

from fastapi import HTTPException

from src.server.database import thread_post_files as files_db
from src.server.database import thread_posts as posts_db
from src.server.models.chat_attachment import served_type
from src.server.models.thread_post import ThreadPost, thread_post
from src.server.preview_proxy.page_bridge import bridge_for, bridged, parse_inject
from src.server.services.served_paths import is_utf8
from src.server.services.store_multipart import STORE_UNREACHABLE
from src.server.services.thread_posts import placing
from src.server.services.thread_posts.service import reach_chat
from src.server.services.thread_posts.stored_files import read_whole
from src.server.utils.http_headers import content_disposition
from src.server.utils.pg_sanitize import normalize_uuid
from src.utils.storage import get_bytes_range, get_signed_url

#: How long a signed address works: long enough for a slow click-through,
#: short enough that a copied one is not a standing share.
LINK_TTL_S = 300


def _missing(type_: str, message: str) -> NoReturn:
    raise HTTPException(status_code=404, detail={"type": type_, "message": message})


def opens_inline(mime_type: str) -> bool:
    """Whether a file may open in the browser rather than download: an
    image or a PDF, which a browser shows without running anything of it."""
    return served_type(mime_type) == mime_type


def disposition(name: str, mime_type: str, *, download: bool) -> str:
    inline = not download and opens_inline(mime_type)
    return content_disposition(name, disposition="inline" if inline else "attachment")


async def _file_of(thread_id: str, post_id: str, file_id: str) -> dict[str, Any]:
    """The file, while the post is of the chat and the file of the post;
    404 otherwise."""
    found = await files_db.file_of_post(normalize_uuid(thread_id) or thread_id, post_id, file_id)
    if not found["post"]:
        _missing("post_not_found", "No message with that id in this chat. Read the chat again.")
    if found["file"] is None:
        _missing("file_not_found", "That message has no such file.")
    return found["file"]


async def _file(caller: str, thread_id: str, post_id: str, file_id: str) -> dict[str, Any]:
    """:func:`_file_of`, once the caller reaches the chat."""
    await reach_chat(caller, thread_id)
    return await _file_of(thread_id, post_id, file_id)


@dataclass(frozen=True)
class FileLink:
    #: None when Postgres holds the bytes: they are read from ``/content``.
    url: Optional[str]
    expires_at: Optional[datetime]


async def file_link(
    caller: str, thread_id: str, post_id: str, file_id: str, *, download: bool = False
) -> FileLink:
    """A short-lived signed address for the file's store object, with its
    name in the response's disposition; 503 when the store cannot sign."""
    row = await _file(caller, thread_id, post_id, file_id)
    if not row["object_key"]:
        return FileLink(None, None)
    expires_at = datetime.now(UTC) + timedelta(seconds=LINK_TTL_S)
    url = await asyncio.to_thread(
        get_signed_url,
        row["object_key"],
        LINK_TTL_S,
        content_disposition=disposition(row["name"], row["mime_type"], download=download),
        content_type=served_type(row["mime_type"]),
        for_browser=True,
    )
    if url is None:
        raise HTTPException(status_code=503, detail=STORE_UNREACHABLE)
    return FileLink(url, expires_at)


@dataclass(frozen=True)
class FileBytes:
    file_id: str
    name: str
    mime_type: str
    size: int
    object_key: Optional[str]


def bytes_of(row: dict[str, Any]) -> FileBytes:
    return FileBytes(
        row["file_id"], row["name"], row["mime_type"], int(row["size"]), row["object_key"]
    )


async def file_bytes(caller: str, thread_id: str, post_id: str, file_id: str) -> FileBytes:
    """A file on a message of the chat, to serve its bytes from wherever
    they are held (:func:`stream`)."""
    return bytes_of(await _file(caller, thread_id, post_id, file_id))


#: How much of a file one read takes while it streams: the store's reads are
#: larger, as Drive's are.
_DB_CHUNK = 1024 * 1024
_STORE_CHUNK = 4 * 1024 * 1024


async def _read_range(found: FileBytes, offset: int, length: int) -> bytes:
    if found.object_key:
        data = await asyncio.to_thread(get_bytes_range, found.object_key, offset, length)
    else:
        data = await files_db.file_content_range(found.file_id, offset, length)
    if data is None:
        raise HTTPException(status_code=503, detail=STORE_UNREACHABLE)
    return data


async def stream(found: FileBytes, start: int, end: int) -> AsyncIterator[bytes]:
    """Bytes ``start`` to ``end`` (exclusive), a chunk at a time, never the
    file whole. The first chunk is read before this returns, so a store
    that does not answer is a 503, not a cut body."""
    chunk = _STORE_CHUNK if found.object_key else _DB_CHUNK
    first = await _read_range(found, start, min(chunk, end - start)) if end > start else b""

    async def rest() -> AsyncIterator[bytes]:
        if first:
            yield first
        at = start + len(first)
        while at < end:
            data = await _read_range(found, at, min(chunk, end - at))
            if not data:
                return
            yield data
            at += len(data)

    return rest()


#: The most a page is read whole for, to splice the bridge into it.
PAGE_MAX_BYTES = 32 * 1024 * 1024
_PAGE_NAMES = (".html", ".htm")


@dataclass(frozen=True)
class Page:
    content: bytes
    etag: str


async def page(caller: str, thread_id: str, post_id: str, file_id: str, inject: str) -> Page:
    """An HTML file's text with the page bridge ``inject`` asks for
    (``comments`` or ``view``) in its head. 409 ``not_a_page`` for any other
    file, 413 ``too_large`` past :data:`PAGE_MAX_BYTES`, 409 ``not_text``
    for a page not in UTF-8, which opens as it is."""
    asked = parse_inject(inject)
    if asked is None:
        raise HTTPException(
            status_code=422,
            detail={"type": "invalid_inject", "message": "inject takes comments or view."},
        )
    row = await _file(caller, thread_id, post_id, file_id)
    if not str(row["name"]).lower().endswith(_PAGE_NAMES):
        raise HTTPException(
            status_code=409,
            detail={"type": "not_a_page", "message": "Only an HTML file opens as a page."},
        )
    if int(row["size"]) > PAGE_MAX_BYTES:
        raise HTTPException(
            status_code=413,
            detail={"type": "too_large", "message": "The page is too large to open here."},
        )
    document = await read_whole(row)
    bridge = bridge_for(asked)
    data = await bridged(document, bridge) if is_utf8(document) else document
    if data is document:
        raise HTTPException(
            status_code=409,
            detail={"type": "not_text", "message": "The page is not UTF-8, so it opens as it is."},
        )
    # A file id's bytes never change, so the id and the bridge name them.
    return Page(data, f'"{row["file_id"]}.{bridge.digest}"')


async def spots(caller: str, thread_id: str, post_id: str, file_id: str) -> list[ThreadPost]:
    """Every message on a place in the file and its comments, oldest first, up to ``posts_db.SPOTS_MAX``."""
    await _file(caller, thread_id, post_id, file_id)
    thread_id = normalize_uuid(thread_id) or thread_id
    rows = await posts_db.spots_of_file(thread_id, str(normalize_uuid(file_id)))
    return [thread_post(r) for r in rows]


async def save(caller: str, thread_id: str, post_id: str, file_id: str) -> str:
    """Put the file into the chat's shared workspace's folder now, by the
    rule that lets a member upload there (``placing.put_in_folder``); the
    path it took. The server does it by itself once the workspace runs: this
    is for a member who will not wait, and says why it cannot be yet."""
    workspace_id, found = await reach_chat(caller, thread_id)
    row = await _file_of(thread_id, post_id, file_id)
    path = await placing.put_in_folder(workspace_id, caller, row)
    await placing.announce(
        thread_id=normalize_uuid(thread_id) or thread_id,
        workspace_id=workspace_id,
        org_id=found.org_id,
        post_id=str(row["post_id"]),
        parent_id=row.get("parent_id"),
        file_id=str(row["file_id"]),
        path=path,
    )
    return path
