"""The Drive over HTTP, for its surfaces (the REST API, the knowledge base's
routes and the mount's actions): entity tags, byte ranges, receiving a save's
body, a route's errors and who a change is recorded as made by."""

from __future__ import annotations

import logging
import re
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any

from fastapi import HTTPException, Request, Response

from src.server.database.drive.records import Content
from src.server.database.pool import DATABASE_UNAVAILABLE
from src.server.dependencies.principal import Principal, computer_call
from src.server.services.drive import service as drive
from src.server.services.drive.errors import http_status
from src.server.services.drive.service import Actor, DriveError, Limits
from src.server.utils.api import database_unavailable
from src.server.utils.bounded import gather_bounded
from src.server.utils.file_slices import slices_response
from src.server.utils.uploads import read_body

logger = logging.getLogger(__name__)

#: Names one stretch of work (``Actor.sitting``): a client's saves to one
#: file under it are one version.
SITTING_HEADER = "X-Drive-Sitting"
_SITTING_MAX = 200

_RANGE = re.compile(r"bytes=(\d*)-(\d*)")


def etag_of(header: str | None) -> str | None:
    """An entity tag as sent, unquoted, without ``W/``; ``*`` stays ``*``."""
    if header is None:
        return None
    return header.strip().removeprefix("W/").strip('"').lower()


def byte_range(header: str | None, size: int) -> tuple[int, int] | None:
    """``(start, end)``, end exclusive, of the one range ``header`` asks
    for; None for the whole file. Several ranges, or a malformed one, are
    answered whole, which a server may always do.

    Raises:
        DriveError: ``invalid_range``, for a range wholly past the end.
    """
    match = _RANGE.fullmatch((header or "").strip())
    if match is None or not (match[1] or match[2]):
        return None
    if not match[1]:
        start, end = max(0, size - int(match[2])), size
    else:
        start = int(match[1])
        end = min(size, int(match[2]) + 1) if match[2] else size
        if match[2] and int(match[2]) < start:
            return None
    if start >= size or start >= end:
        raise DriveError("invalid_range", "Range not satisfiable")
    return start, end


def asked_part(
    request: Request, headers: dict[str, str], *, tag: str, size: int
) -> tuple[int, int, int]:
    """How a read of a file of ``size`` bytes tagged ``tag`` is answered: the
    status (304, 206 for a range of it, else 200) and the bytes it sends, start
    to end, exclusive. ``headers`` get what says so.

    Raises:
        HTTPException: 416, for a range wholly past the end.
    """
    headers |= {"ETag": f'"{tag}"', "Accept-Ranges": "bytes"}
    if etag_of(request.headers.get("if-none-match")) == tag:
        return 304, 0, 0
    span = None
    if_range = request.headers.get("if-range")
    if if_range is None or etag_of(if_range) == tag:
        try:
            span = byte_range(request.headers.get("range"), size)
        except DriveError as e:
            raise http_error(e, {**headers, "Content-Range": f"bytes */{size}"}) from None
    start, end = span if span is not None else (0, size)
    headers["Content-Length"] = str(end - start)
    if span is None:
        return 200, start, end
    headers["Content-Range"] = f"bytes {start}-{end - 1}/{size}"
    return 206, start, end


async def sliced_part(
    found: Content, spans: Sequence[tuple[int, int]], media: str, headers: Mapping[str, str]
) -> Response:
    """``found``'s bytes at each ``(first, last)`` of ``spans``, under the
    ``headers`` :func:`asked_part` wrote for the first alone.

    Raises:
        HTTPException: 416, for one wholly past the end.
    """
    kept = {k: v for k, v in headers.items() if k not in ("Content-Range", "Content-Length")}
    if any(first >= found.size for first, _ in spans):
        past = DriveError("invalid_range", "Range not satisfiable")
        raise http_error(past, {**kept, "Content-Range": f"bytes */{found.size}"})

    async def read(span: tuple[int, int]) -> tuple[int, bytes]:
        first, last = span
        return first, await drive.read_range(found, first, last - first + 1)

    with Errors("read a Drive file"):
        parts = await gather_bounded(read, spans)
    return slices_response(parts, size=found.size, mime=media, headers=kept)


@asynccontextmanager
async def receive(request: Request, bounds: Limits) -> AsyncIterator[bytes]:
    """A save's body, read once room for it is held (``drive.holding``) and
    refused as ``too_large`` past what one request carries: before it is
    read when its declared length already is."""
    cap = bounds.max_request_bytes
    declared = request.headers.get("content-length")
    size = int(declared) if declared and declared.isdigit() else cap
    bounds.too_large(size, cap)
    async with drive.holding(size):
        data = await read_body(request, cap)
        bounds.too_large(len(data), cap)
        yield data


def http_error(e: DriveError, headers: dict[str, str] | None = None) -> HTTPException:
    """``e`` as the API answers it."""
    if e.code == "unavailable":
        wait = e.retry_after or 2
        headers = {"Retry-After": str(wait), **(headers or {})}
    detail: dict[str, Any] = {"type": e.code, "message": e.message, **e.details}
    return HTTPException(status_code=http_status(e.code), detail=detail, headers=headers)


class Errors:
    """Answers a route's Drive and database failures as the API's errors."""

    def __init__(self, action: str) -> None:
        self.action = action

    def __enter__(self) -> None:
        return None

    def __exit__(self, kind: Any, error: BaseException | None, tb: Any) -> bool:
        if isinstance(error, DriveError):
            raise http_error(error) from None
        if isinstance(error, DATABASE_UNAVAILABLE):
            raise database_unavailable(self.action, logger, error) from None
        return False


def actor(principal: Principal, request: Request) -> Actor:
    """Who a request's change is recorded as made by: a computer's token is
    its agent, for the thread the call reports, anything else the person;
    either under the sitting the request names."""
    sitting = (request.headers.get(SITTING_HEADER) or "").strip()[:_SITTING_MAX] or None
    if principal.computer_id is not None:
        call = computer_call(request.scope)
        return Actor(
            kind="agent",
            user_id=principal.user_id,
            via="cli",
            thread_id=call.thread_id if call is not None else None,
            computer_id=principal.computer_id,
            sitting=sitting,
        )
    via = {"session": "app", "service": "api"}.get(principal.auth, "cli")
    return Actor(kind="person", user_id=principal.user_id, via=via, sitting=sitting)
