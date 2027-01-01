"""A file kept with a page on the reading list: the user's notes on it, as they
were when they were kept.

The bytes go to the server's object storage through ``pack_api.files``, and
the item's row keeps what names the copy. So it opens the same after the
original changes or goes, and closes again to a reader who loses a team's or a
shared workspace's file.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel

from src.packs.example import reading_list
from src.server.pack_api import files
from src.server.pack_api.http import CurrentUserId

router = APIRouter(prefix="/api/v1/example/reading-list", tags=["Example"])

MAX_BYTES = 1_000_000

_STATUS = {"missing": 404, "too_large": 413, "unavailable": 503}


class KeepNoteRequest(BaseModel):
    workspace_id: str
    #: As the agent names it: in the workspace's folder, or a Drive's under
    #: ``.agents/drive/``.
    path: str


class NoteResponse(BaseModel):
    name: str
    size: int


@router.put("/{item_id}/note", response_model=NoteResponse)
async def keep_note(
    item_id: str, request: KeepNoteRequest, user_id: CurrentUserId
) -> NoteResponse:
    if await reading_list.row(user_id, item_id) is None:
        raise HTTPException(status_code=404, detail="No such reading list item")
    if not files.keeps_files():
        raise HTTPException(status_code=503, detail="This server keeps no files")
    try:
        # Checks that the user reaches the workspace, and what it may read.
        [copy] = await files.copies_for(
            user_id, request.workspace_id, [request.path], each_max=MAX_BYTES, total_max=MAX_BYTES
        )
        file = copy.file
        sha256 = await files.keep_file(reading_list.PACK, user_id, file.content, file.mime_type)
    except files.NotRead as e:
        raise HTTPException(status_code=_STATUS[e.why], detail=f"Not kept: {e.path}") from e
    except files.StoreUnreachable as e:
        raise HTTPException(status_code=503, detail="Not kept: try again shortly") from e
    note: dict[str, Any] = {
        "sha256": sha256,
        "name": file.name,
        "mime_type": file.mime_type,
        "shared": copy.shared,
        "space_id": copy.drive.space_id if copy.drive else None,
        "workspace_id": copy.drive.workspace_id if copy.drive else request.workspace_id,
    }
    if not await reading_list.set_note(user_id, item_id, note):
        raise HTTPException(status_code=404, detail="No such reading list item")
    return NoteResponse(name=file.name, size=len(file.content))


@router.get("/{item_id}/note")
async def open_note(item_id: str, user_id: CurrentUserId) -> Response:
    note = (await reading_list.row(user_id, item_id) or {}).get("note")
    if note is None:
        raise HTTPException(status_code=404, detail="No note is kept with this item")
    if note["shared"] and not await files.still_reaches(
        user_id, space_id=note["space_id"], workspace_id=note["workspace_id"]
    ):
        raise HTTPException(status_code=403, detail="You no longer have access to this file")
    return await files.kept_file(
        reading_list.PACK,
        user_id,
        note["sha256"],
        name=note["name"],
        mime_type=note["mime_type"],
        download=False,
    )
