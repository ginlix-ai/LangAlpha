"""The reading list's routes: the web page reads it, adds to it and removes
items."""

from __future__ import annotations

from dataclasses import asdict

from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel

from src.packs.example import reading_list
from src.server.pack_api.http import CurrentUserId, pack_refusal

router = APIRouter(prefix="/api/v1/example/reading-list", tags=["Example"])


class ReadingItemResponse(BaseModel):
    id: str
    url: str
    title: str
    added_at: str


class ReadingListResponse(BaseModel):
    items: list[ReadingItemResponse]


class AddReadingItemRequest(BaseModel):
    url: str
    #: Left out, the page is listed under its address.
    title: str | None = None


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


@router.post("", response_model=ReadingItemResponse, status_code=201)
async def add_reading_item(
    request: AddReadingItemRequest, user_id: CurrentUserId
) -> ReadingItemResponse:
    try:
        item = await reading_list.add_item(user_id, request.url, request.title or request.url)
    except reading_list.ListFull as e:
        # The pack's own code: the app words it, and a client that does not
        # know it shows the message.
        raise pack_refusal(
            reading_list.PACK,
            "list_full",
            "Your reading list is full. Remove one to add another.",
            limit=reading_list.LIMIT,
        ) from e
    except reading_list.NotAddable as e:
        raise HTTPException(status_code=400, detail=f"Not added: {e}.") from e
    except (reading_list.StoreMissing, reading_list.StoreSlow) as e:
        raise _unavailable(e) from e
    return ReadingItemResponse(**asdict(item))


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
