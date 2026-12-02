"""The reading list's routes: the web page reads it and removes items."""

from __future__ import annotations

from dataclasses import asdict

from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel

from src.packs.example import reading_list
from src.server.utils.api import CurrentUserId

router = APIRouter(prefix="/api/v1/example/reading-list", tags=["Example"])


class ReadingItemResponse(BaseModel):
    id: str
    url: str
    title: str
    added_at: str


class ReadingListResponse(BaseModel):
    items: list[ReadingItemResponse]


def _unavailable(error: reading_list.StoreMissing | reading_list.StoreSlow) -> HTTPException:
    # As the base's store routes answer a slow store
    # (``src/server/app/_store_helpers.py``).
    if isinstance(error, reading_list.StoreSlow):
        return HTTPException(status_code=504, detail="Long-term store timed out. Retry shortly.")
    return HTTPException(status_code=503, detail=str(error))


@router.get("", response_model=ReadingListResponse)
async def get_reading_list(user_id: CurrentUserId) -> ReadingListResponse:
    try:
        items = await reading_list.list_items(user_id)
    except (reading_list.StoreMissing, reading_list.StoreSlow) as e:
        raise _unavailable(e) from e
    return ReadingListResponse(
        items=[ReadingItemResponse(**asdict(item)) for item in items]
    )


@router.delete("/{item_id}", status_code=204)
async def delete_reading_item(item_id: str, user_id: CurrentUserId) -> Response:
    # An id no add could have made is refused before it reaches the store.
    if not reading_list.is_item_id(item_id):
        raise HTTPException(status_code=400, detail="Not a reading list item id")
    try:
        deleted = await reading_list.delete_item(user_id, item_id)
    except (reading_list.StoreMissing, reading_list.StoreSlow) as e:
        raise _unavailable(e) from e
    if not deleted:
        raise HTTPException(status_code=404, detail="No such reading list item")
    return Response(status_code=204)
