"""One-shot captures of a chart or layout on screen. Only the tab that supplied a turn's view can answer."""

import asyncio
import json
from typing import Literal
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from src.server.pack_api.cache import get_cache_client
from src.server.pack_api.feed import publish_pack_event
from src.server.pack_api.http import CurrentUserId, PersonalAgentUserId

router = APIRouter()


def _capture_key(user: str, request_id: UUID | Literal["busy"]) -> str:
    return f"finance:layout-capture:{user}:{request_id}"


class Capture(BaseModel):
    png: str = Field(
        max_length=8_000_000, pattern=r"^data:image/png;base64,[A-Za-z0-9+/]+=*$"
    )
    report: str = Field(max_length=12000)


class CaptureFailure(BaseModel):
    error: Literal["blank", "oversize", "changed", "unavailable"]


@router.post("/inspect/{view_id}")
async def inspect(view_id: UUID, user: PersonalAgentUserId):
    cache = get_cache_client()
    request_id = uuid4()
    key = _capture_key(user, request_id)
    lock = _capture_key(user, "busy")
    if await cache.acquire_lock(lock, str(request_id), ttl_ms=12000) is False:
        raise HTTPException(429, "Another chart capture is running. Try again in a few seconds.")
    try:
        if not await cache.set(key, "waiting", ttl=12):
            raise HTTPException(503, "Live capture is unavailable.")
        await publish_pack_event(
            user,
            "finance",
            "layout_capture",
            view_id=str(view_id),
            request_id=str(request_id),
        )
        for _ in range(40):
            await asyncio.sleep(0.2)
            reply = await cache.get(key)
            if reply is None:
                raise HTTPException(503, "Live capture is unavailable.")
            if isinstance(reply, dict):
                if "error" in reply:
                    if reply["error"] == "oversize":
                        raise HTTPException(502, "The capture is too large to send.")
                    raise HTTPException(502, f"The capture failed ({reply['error']}). Try once more.")
                return reply
        raise HTTPException(
            504,
            "The tab that sent the message did not answer. The user may have closed it or moved to another chart.",
        )
    finally:
        await cache.release_lock(lock, str(request_id))
        await cache.delete(key)


@router.post("/capture/{request_id}", status_code=204)
async def capture(request_id: UUID, body: Capture | CaptureFailure, user: CurrentUserId):
    cache = get_cache_client()
    key = _capture_key(user, request_id)
    # swap compares the serialized value and preserves the inspection deadline.
    try:
        accepted = await cache.swap(key, json.dumps("waiting"), body.model_dump_json())
    except Exception as exc:
        raise HTTPException(503, "Could not deliver layout capture") from exc
    if not accepted:
        raise HTTPException(404, "Inspection expired")
