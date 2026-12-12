"""
SEC EDGAR Document Proxy.

Proxies requests to SEC EDGAR to bypass CORS restrictions for iframe embedding.
SEC filings are immutable once published, so aggressive caching is safe.
"""

import asyncio
import logging
import re
import zlib
from urllib.parse import urljoin, urlparse

import httpx
from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import Response

from src.data_client.edgar_access import EdgarIdentityMissing, edgar_headers
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/sec-proxy", tags=["SEC Proxy"])
_ROUTE = "/api/v1/sec-proxy/document"

# Allowed SEC domains for security
ALLOWED_HOSTS = {"www.sec.gov", "sec.gov", "efts.sec.gov"}

# Redirects followed, each to an allowed host, before the fetch gives up.
_MAX_REDIRECTS = 5

# The most of a document the proxy holds, decoded. A filing's primary
# document with inline XBRL runs to tens of megabytes; past this it is read on
# EDGAR itself.
_MAX_DOCUMENT_BYTES = 64 * 1024 * 1024

# Asked as gzip, which EDGAR sends at a tenth of a filing's size or less (a
# 13 MB 10-K crosses the network as 0.8 MB). The answer is decoded here
# with each step's output bounded: httpx's decoder expands a chunk whole, and
# a few kilobytes of gzip inflate to many megabytes before a cap could see
# them. Only the encodings a server falls back to are read.
_ACCEPT_ENCODING = "gzip"
_DECODERS = {
    "gzip": lambda: zlib.decompressobj(zlib.MAX_WBITS | 16),
    "x-gzip": lambda: zlib.decompressobj(zlib.MAX_WBITS | 16),
    "deflate": zlib.decompressobj,
}

# What the viewer shows in place; anything else is handed over as a download.
_INLINE_TYPES = frozenset({"text/html", "text/plain"})
_CHARSET = re.compile(r"charset\s*=\s*\"?([A-Za-z0-9._:-]{1,40})", re.IGNORECASE)

# The filing is served from the API's own origin, so it is given an opaque
# origin of its own and no script, whether framed or opened as a page: it can
# reach neither the app's cookies and storage nor the API with them. A filing
# is static HTML styled inline; images load from EDGAR or data: URLs, nothing
# else loads. A link with a target may open its own tab, as an ordinary page.
_DOCUMENT_CSP = (
    "sandbox allow-popups allow-popups-to-escape-sandbox; "
    "default-src 'none'; style-src 'unsafe-inline'; "
    "img-src https://www.sec.gov https://sec.gov data:; "
    "form-action 'none'; base-uri 'none'"
)


# Fetches in flight at once, process-wide. Each can hold a decoded document of
# up to the cap, and each goes to EDGAR under this deployment's identity. A
# request that cannot get a slot in time is told to come back.
_CONCURRENT_FETCHES = 4
_SLOT_WAIT_SECONDS = 5.0
_RETRY_AFTER_SECONDS = 5
_FETCH_SLOTS = asyncio.Semaphore(_CONCURRENT_FETCHES)


class _TooLarge(Exception):
    pass


def _is_sec_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
    except ValueError:
        return False
    return parsed.scheme == "https" and parsed.hostname in ALLOWED_HOSTS


def _host(url: str) -> str:
    try:
        return urlparse(url).hostname or "?"
    except ValueError:
        return "?"

# The viewer frames a filing in a rounded panel, and a filing rarely styles a
# scrollbar of its own, so the browser's would run flush against that panel's
# edge. This one matches the app's (web/src/styles/tokens.css). A filing gets
# no theme, so its thumb is a fixed grey that reads on a white page.
_FILING_SCROLLBARS = (
    b"<style>"
    b"::-webkit-scrollbar{width:12px;height:12px}"
    b"::-webkit-scrollbar-track{background:transparent;margin:4px}"
    b"::-webkit-scrollbar-thumb{background-color:rgba(128,128,128,.45);"
    b"background-clip:padding-box;border:3px solid transparent;border-radius:6px}"
    b"::-webkit-scrollbar-thumb:hover{background-color:rgba(128,128,128,.7)}"
    b"</style>"
)
# A filing's <head> opens within its first few kilobytes. Bounding the search
# keeps a multi-megabyte filing without one, or with a run of unclosed "<head",
# from tying up the event loop on a scan of the whole document.
_HEAD_OPEN = re.compile(rb"<head\b[^>]{0,1024}>", re.IGNORECASE)
_HEAD_WINDOW = 64 * 1024
_STYLES_OWN_SCROLLBAR = re.compile(rb"-webkit-scrollbar", re.IGNORECASE)


def _with_filing_scrollbars(body: bytes | bytearray) -> bytes | bytearray:
    """Splice the scrollbar style in after <head>.

    Never ahead of the doctype, where it would drop the filing into quirks
    mode, so a document without a <head> keeps the browser's scrollbar. A
    filing with WebKit scrollbar rules of its own keeps those whole: the two
    would merge rule by rule, and a narrow scrollbar less the inset paints no
    thumb at all.
    """
    if _STYLES_OWN_SCROLLBAR.search(body):
        return body
    match = _HEAD_OPEN.search(body, 0, _HEAD_WINDOW)
    if match is None:
        return body
    view = memoryview(body)
    return b"".join((view[: match.end()], _FILING_SCROLLBARS, view[match.end() :]))


@router.get("/document")
async def proxy_sec_document(
    url: str = Query(..., description="SEC EDGAR document URL"),
):
    """Proxy SEC EDGAR documents to bypass CORS for iframe embedding."""
    if not _is_sec_url(url):
        refused(
            logger, "sec_proxy.destination",
            "SEC proxy refused a document on %s: only https on %s is fetched",
            _host(url), ", ".join(sorted(ALLOWED_HOSTS)), key=_ROUTE,
        )
        raise HTTPException(
            status_code=400,
            detail="Only SEC EDGAR URLs (sec.gov) are allowed",
        )

    try:
        headers = {**edgar_headers(), "Accept-Encoding": _ACCEPT_ENCODING}
    except EdgarIdentityMissing:
        raise HTTPException(
            status_code=503,
            detail="SEC EDGAR access is not configured on this server (EDGAR_IDENTITY)",
        )

    try:
        await asyncio.wait_for(_FETCH_SLOTS.acquire(), timeout=_SLOT_WAIT_SECONDS)
    except asyncio.TimeoutError:
        refused(
            logger, "sec_proxy.busy",
            "SEC proxy answered 503 on %s: all %d fetch slots stayed taken for %.0fs",
            _ROUTE, _CONCURRENT_FETCHES, _SLOT_WAIT_SECONDS, key=_ROUTE,
        )
        raise HTTPException(
            status_code=503,
            detail="SEC proxy is busy, try again shortly",
            headers={"Retry-After": str(_RETRY_AFTER_SECONDS)},
        )
    try:
        return await _fetch_document(url, headers)
    finally:
        _FETCH_SLOTS.release()


async def _fetch_document(url: str, headers: dict[str, str]) -> Response:
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            # Redirects are followed here, each target checked as the first
            # URL was, so the proxy only ever fetches from SEC hosts.
            for _ in range(_MAX_REDIRECTS + 1):
                resp = await client.send(
                    client.build_request("GET", url, headers=headers), stream=True
                )
                try:
                    if not resp.is_redirect:
                        resp.raise_for_status()
                        content = await _read_capped(resp)
                        break
                finally:
                    await resp.aclose()
                url = urljoin(str(resp.url), resp.headers["location"])
                if not _is_sec_url(url):
                    refused(
                        logger, "sec_proxy.redirect",
                        "SEC proxy refused a redirect to %s: only https on SEC hosts is followed",
                        _host(url),
                        key=_host(url),
                    )
                    raise HTTPException(
                        status_code=502, detail="SEC EDGAR redirected outside sec.gov"
                    )
            else:
                refused(
                    logger, "sec_proxy.redirect",
                    "SEC proxy gave up after %d redirects, the last to %s",
                    _MAX_REDIRECTS, _host(url), key=_host(url),
                )
                raise HTTPException(status_code=502, detail="SEC EDGAR redirected too many times")
    except _TooLarge:
        refused(
            logger, "sec_proxy.document_size",
            "SEC proxy refused a document from %s past its cap of %d MB",
            _host(url), _MAX_DOCUMENT_BYTES // (1024 * 1024), key=_host(url),
        )
        raise HTTPException(
            status_code=502, detail="SEC EDGAR document is too large to show here"
        )
    except httpx.TimeoutException:
        raise HTTPException(status_code=504, detail="SEC EDGAR request timed out")
    except httpx.HTTPStatusError as e:
        raise HTTPException(
            status_code=e.response.status_code,
            detail=f"SEC EDGAR returned {e.response.status_code}",
        )
    except httpx.HTTPError as e:
        logger.warning(f"SEC proxy fetch failed: {e}")
        raise HTTPException(status_code=502, detail="Failed to fetch from SEC EDGAR")

    upstream_type = resp.headers.get("content-type", "text/html")
    media = upstream_type.split(";", 1)[0].strip().lower()
    response_headers = {
        "Cache-Control": "public, max-age=86400",
        "Content-Security-Policy": _DOCUMENT_CSP,
        "X-Content-Type-Options": "nosniff",
    }
    if media in _INLINE_TYPES:
        charset = _CHARSET.search(upstream_type)
        media_type = f"{media}; charset={charset.group(1)}" if charset else media
        if media == "text/html":
            content = _with_filing_scrollbars(content)
    else:
        refused(
            logger, "sec_proxy.download_only",
            "SEC proxy served a %s document from %s as a download, not in the viewer: "
            "only text/html and text/plain are shown in place",
            media[:80], _host(url), key=media[:80],
        )
        media_type = "application/octet-stream"
        response_headers["Content-Disposition"] = "attachment"

    if not isinstance(content, bytes):
        content = bytes(content)
    return Response(content=content, media_type=media_type, headers=response_headers)


async def _read_capped(resp: httpx.Response) -> bytearray:
    """The body, decoded, or ``_TooLarge`` once the bytes received or the
    decoded document pass the cap. Streamed, since a Content-Length is only a
    claim; one already past the cap is refused unread (a compressed length is
    never more than the decoded one)."""
    declared = resp.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > _MAX_DOCUMENT_BYTES:
        raise _TooLarge
    encoding = resp.headers.get("content-encoding", "identity").strip().lower()
    decoder = None
    if encoding not in ("", "identity"):
        if encoding not in _DECODERS:
            refused(
                logger, "sec_proxy.encoding",
                "SEC proxy refused a document from %s sent as %r: it reads only %s",
                resp.request.url.host, encoding[:40], ", ".join(sorted(_DECODERS)),
                key=encoding[:40],
            )
            raise httpx.DecodingError(f"unread encoding {encoding!r}", request=resp.request)
        decoder = _DECODERS[encoding]()
    received = 0
    body = bytearray()
    async for chunk in resp.aiter_raw():
        received += len(chunk)
        if received > _MAX_DOCUMENT_BYTES:
            raise _TooLarge
        if decoder is None:
            body.extend(chunk)
        data = chunk if decoder is not None else b""
        while data:
            if decoder.eof:
                # A gzip body may be several members back to back: the bytes
                # after one member's end begin the next.
                decoder = _DECODERS[encoding]()
            try:
                # At most one byte past the cap: what is left stays unread.
                body.extend(decoder.decompress(data, _MAX_DOCUMENT_BYTES + 1 - len(body)))
            except zlib.error as e:
                raise httpx.DecodingError(str(e), request=resp.request) from None
            if len(body) > _MAX_DOCUMENT_BYTES:
                raise _TooLarge
            data = decoder.unused_data if decoder.eof else decoder.unconsumed_tail
        if len(body) > _MAX_DOCUMENT_BYTES:
            raise _TooLarge
    return body
