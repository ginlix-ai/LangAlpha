"""Files a pack keeps beside its own rows, in object storage.

A row that must open a file as it was names the copy by its digest. The same
bytes are stored once per user and pack, and nothing here deletes one: the
pack's rows are the only record of who still needs it.
"""

from __future__ import annotations

import asyncio
import hashlib

from fastapi import HTTPException, Response

from src.server.database.blob_keys import pack_file_key
from src.server.models.chat_attachment import served_type
from src.server.services.store_multipart import STORE_UNREACHABLE, StoreUnreachable
from src.server.utils.http_headers import INERT_FILE_HEADERS, content_disposition
from src.utils.storage import (
    does_object_exist,
    get_bytes,
    is_storage_enabled,
    upload_bytes,
)


def keeps_files() -> bool:
    """Whether this server has object storage to keep them in."""
    return is_storage_enabled()


async def keep_file(pack: str, user_id: str, content: bytes, mime_type: str) -> str:
    """Store ``content`` for ``pack``'s rows of ``user_id``; its sha256, which
    ``kept_file`` reads it by. Raises ``StoreUnreachable``."""
    sha256 = await asyncio.to_thread(lambda: hashlib.sha256(content).hexdigest())
    key = pack_file_key(pack, user_id, sha256)
    if await asyncio.to_thread(does_object_exist, key):
        return sha256
    stored = await asyncio.to_thread(
        upload_bytes,
        key,
        content,
        content_type=served_type(mime_type),
        max_size=len(content),
    )
    if not stored:
        raise StoreUnreachable
    return sha256


async def kept_file(
    pack: str, user_id: str, sha256: str, *, name: str, mime_type: str, download: bool
) -> Response:
    """What ``keep_file`` stored, as a route answers with it: served inert,
    under a type a browser runs nothing of, and downloaded unless it is an
    image or a PDF. 503 when the store does not answer."""
    content = await asyncio.to_thread(get_bytes, pack_file_key(pack, user_id, sha256))
    if content is None:
        raise HTTPException(status_code=503, detail=STORE_UNREACHABLE)
    served = served_type(mime_type)
    inline = served == mime_type and not download
    return Response(
        content,
        media_type=served,
        headers={
            "Content-Disposition": content_disposition(
                name, disposition="inline" if inline else "attachment"
            ),
            # Asked for again at each open: who may open it can change.
            "Cache-Control": "private, no-cache",
            "ETag": f'"{sha256}"',
            **INERT_FILE_HEADERS,
        },
    )
