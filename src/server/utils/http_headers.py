"""HTTP header builders that survive non-ASCII inputs.

Starlette encodes header values as latin-1 and 500s on anything else, so
filenames with CJK / emoji / accented characters must be encoded per RFC 6266
before they reach the response layer.
"""

from __future__ import annotations

import re
from typing import Literal
from urllib.parse import quote

# Printable ASCII minus quote, backslash, and the separators that break
# Starlette's latin-1 header encoder or downstream parsers. Anything else is
# replaced with an underscore in the ASCII fallback; the original (unicode)
# name flows through the ``filename*`` parameter per RFC 6266.
_ASCII_FILENAME_RE = re.compile(r"[^\w.\-+@~ ]", re.ASCII)


def content_disposition(
    filename: str,
    *,
    disposition: Literal["inline", "attachment"] = "attachment",
    fallback: str = "download",
) -> str:
    """Build an RFC 6266-compliant Content-Disposition header value.

    Pure-ASCII clients see ``filename="..."``; modern clients prefer the
    ``filename*=UTF-8''<percent-encoded>`` parameter and recover the original
    unicode name (e.g. CJK or emoji).

    Without this we'd hit Starlette's latin-1 header encoder and 500 the
    download endpoint for every file whose name contains a non-latin-1
    character — and we'd accept whatever quote/CR/LF the caller injected via
    upload metadata.
    """
    cleaned = filename.replace("\r", "").replace("\n", "").replace('"', "")
    ascii_fallback = _ASCII_FILENAME_RE.sub("_", cleaned)
    if not ascii_fallback or ascii_fallback.isspace():
        ascii_fallback = fallback
    encoded = quote(cleaned, safe="")
    return (
        f'{disposition}; filename="{ascii_fallback}"; '
        f"filename*=UTF-8''{encoded}"
    )


#: For a response that carries a file's bytes from the app's own origin for
#: the app to read, never to run: the browser keeps to the declared type, and
#: a document opened from the URL (an HTML or SVG file, or any type a browser
#: renders with script) gets an opaque origin, runs nothing and loads nothing.
INERT_FILE_HEADERS: dict[str, str] = {
    "Content-Security-Policy": "sandbox; default-src 'none'",
    "X-Content-Type-Options": "nosniff",
}

#: For brand art (logos, icons) served same-origin and unauthenticated:
#: fetched from third parties and, for an MCP server, from bytes the server's
#: own operator chose. SVG is a document format: navigated to directly it
#: executes script under whatever origin served it. ``sandbox`` drops the
#: response into an opaque origin so a mark can never reach the app's session,
#: and ``nosniff`` keeps a mislabelled body from being re-read as HTML. Inline
#: style stays allowed because logos legitimately carry it, and neither header
#: affects the ``<img>`` render that is the only intended use.
INERT_ART_HEADERS: dict[str, str] = {
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; sandbox",
    "X-Content-Type-Options": "nosniff",
}
