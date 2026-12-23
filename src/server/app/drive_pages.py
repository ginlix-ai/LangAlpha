"""An HTML page in the Drive, and its files, for the frame the app shows it in.

``GET|HEAD /api/v1/drive-pages/{grant}/{path}``: the grant is the credential and
says how much of the space the page reads (``services/drive_page_grants``).
Uniform 404 for a grant that is forged or has run out, a file it does not open,
and a space whoever it was minted for no longer reaches.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse

from src.server.app.drive_http import Errors, asked_part, etag_of
from src.server.preview_proxy.page_bridge import Variant, bridge_for, bridged, variant_asked
from src.server.services.drive import service as drive
from src.server.services.drive.service import Content
from src.server.services.drive_page_grants import PAGE_ROUTE, page_file
from src.server.utils.html_policy import html_document_csp

router = APIRouter(prefix=PAGE_ROUTE.rstrip("/"), tags=["Drive"])

#: The most a page is read whole for, to put the bridge in it: as much as a
#: published version holds. A larger one is served as it is.
_BRIDGED_MAX_BYTES = 25 * 1024 * 1024

_PAGE_NAMES = (".html", ".htm")


def _not_found() -> HTTPException:
    # So the page's own script reads the 404 rather than a CORS failure.
    headers = {"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store"}
    return HTTPException(status_code=404, detail="Not found", headers=headers)


@router.api_route("/{grant}/{path:path}", methods=["GET", "HEAD"])
async def get_page_file(
    grant: str,
    path: str,
    request: Request,
    inject: str | None = None,
    # A name of the app's own: a page adds queries to the files it reads (``?v=2``).
    seq: int | None = Query(None, ge=1, alias="drive_version"),
    sec_fetch_dest: Annotated[str | None, Header(include_in_schema=False)] = None,
) -> Response:
    """The file, or its version ``seq``. ``inject`` puts the page bridge in an
    HTML one (``page_bridge``)."""
    with Errors("read a Drive page's file"):
        opened = await page_file(grant, path, seq)
        if opened is None:
            raise _not_found()
        entry, found = opened
        # By the name, as the app picks what it frames as a page: a note renamed
        # to ``.html`` keeps the type it was stored under.
        page = entry.name.lower().endswith(_PAGE_NAMES)
        variant = variant_asked(inject, sec_fetch_dest) if page else None
        headers = {
            "Cache-Control": "private, no-cache",
            "Content-Security-Policy": html_document_csp(),
            "X-Content-Type-Options": "nosniff",
            "Referrer-Policy": "no-referrer",
            "X-Robots-Tag": "noindex",
            # The frame's origin is opaque, so its fetch() and module scripts
            # reach this cross-origin. The grant is the whole credential.
            "Access-Control-Allow-Origin": "*",
            # One address with two bodies: see ``variant_asked``.
            **({"Vary": "Sec-Fetch-Dest"} if page and variant in (None, "nested") else {}),
            # A header, not ``media_type``, which would call text that names no
            # charset UTF-8: a page in another encoding says so itself.
            "Content-Type": "text/html" if page else found.content_type,
        }
        if found.is_text:
            _as_utf8(headers)
        if variant is not None and found.size <= _BRIDGED_MAX_BYTES:
            return await _bridged(request, found, variant, headers)
        status, start, end = asked_part(request, headers, tag=found.sha256, size=found.size)
    if status == 304:
        return Response(status_code=status, headers=headers)
    if request.method == "HEAD":
        return Response(status_code=status, headers=headers)
    return StreamingResponse(drive.stream(found, start, end), status_code=status, headers=headers)


def _as_utf8(headers: dict[str, str]) -> None:
    if "charset" not in headers["Content-Type"]:
        headers["Content-Type"] += "; charset=utf-8"


async def _bridged(
    request: Request, found: Content, variant: Variant, headers: dict[str, str]
) -> Response:
    """The page whole with its bridge. Its tag names the bridge, so it and the
    bytes as they are never stand for each other in a cache."""
    bridge = bridge_for(variant)
    tag = f"{found.sha256}.{bridge.digest}"
    headers["ETag"] = f'"{tag}"'
    if etag_of(request.headers.get("if-none-match")) == tag:
        return Response(status_code=304, headers=headers)
    document = b"".join([chunk async for chunk in drive.stream(found)])
    data = await bridged(document, bridge)
    if data is not document:
        # Only UTF-8 takes the bridge.
        _as_utf8(headers)
    return Response(content=data, headers=headers)
