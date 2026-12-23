"""The page bridge: the script the server puts first in the head of an HTML
document it frames for the app, which speaks to the viewer around the frame
(``bridge/core.js`` says what it does).

A document gets the parts its view needs, inside one function. Every document
the viewer frames gets the ``view`` parts: a published version, and a live file
the panel or a share reads. The owner's live view of a file adds the
``comments-*.js`` parts (``comments``). A live file is bridged only when its URL
asks (``?inject=``, ``parse_inject``), or, in the owner's view, when a page frames
it (``nested``: the stand-ins and a reporter of what the frame loads); a PDF
render or a download reads the bytes as they are. A page in the Drive is
served as a live file is.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from src.server.services.served_paths import is_utf8
from src.server.utils.frame_scrollbars import EMBED_SCROLLBARS, STYLES_OWN_SCROLLBAR

__all__ = [
    "Bridge",
    "Inject",
    "Variant",
    "bridge_for",
    "bridged",
    "is_html",
    "parse_inject",
    "variant_asked",
    "with_bridge",
]

Inject = Literal["view", "comments"]
# What a document is served with: what its URL asks for, or ``nested`` for a
# file a page in the owner's view frames, which asks for nothing.
Variant = Literal["view", "comments", "nested"]

# In the order they run, which is the order their listeners hear an event.
_VIEW_PARTS = ("opaque", "core", "links", "loads", "requests")
_PARTS: dict[Variant, tuple[str, ...]] = {
    "view": _VIEW_PARTS,
    "comments": (
        *_VIEW_PARTS,
        # Compiled from the app's own code by bridge/generate-shared.mjs.
        "comments-shared.generated",
        "comments-text",
        "comments-areas",
        "comments-anchors",
        "comments-parts",
        "comments-mode",
    ),
    "nested": ("opaque", "nested"),
}
# One function around the parts, so nothing they declare is the document's.
# Opened outside a frame, a document has no viewer to speak to. The hello goes
# last, once every part is listening; a frame inside a page has no viewer to
# greet.
_OPEN = "(function () {\n'use strict';\nif (!window.parent || window.parent === window) return;\n"
_HELLO = "\nhello();"
_CLOSE = "\n})();"

# The frame's scheme follows the app's theme, so a document that paints no
# ground of its own shows the app's, not a white sheet under a dark app.
# Ours goes first and in HTML the first such meta wins, so a document that
# declares its own scheme gets none of ours.
_COLOR_SCHEME = b'<meta name="color-scheme" content="light dark">'
_META = re.compile(rb"<meta\b", re.IGNORECASE)
_NAMES_COLOR_SCHEME = re.compile(
    rb"\bname\s*=\s*[\"']?color-scheme\b", re.IGNORECASE
)

_HEAD = re.compile(rb"<head\b", re.IGNORECASE)
_HTML = re.compile(rb"<html\b", re.IGNORECASE)
_DOCTYPE = re.compile(rb"<!doctype\b", re.IGNORECASE)
# Where a document's content begins, or an element whose contents no parser
# takes as the document's tags; a tag after it is text, or inert.
_CONTENT = re.compile(
    rb"<(?:script|style|body|template|title|noscript|textarea|xmp|iframe"
    rb"|noembed|noframes)\b",
    re.IGNORECASE,
)
_COMMENT_OPEN = b"<!--"
# Browsers close one on the misspelled form too, and on ``<!-->`` at once.
_COMMENT_CLOSE = re.compile(rb"--!?>")
_BOM = b"\xef\xbb\xbf"


@dataclass(frozen=True)
class Bridge:
    script: bytes
    # In the ETag of every document it is spliced into, so a changed bridge
    # is a changed document. Covers all ``with_bridge`` may add.
    digest: str
    # Whether the document is the viewer's frame, which takes the app's color
    # scheme and scrollbar. A frame inside a page keeps what the page gives it.
    viewer_frame: bool = True


def _part(name: str) -> str:
    source = (Path(__file__).parent / "bridge" / f"{name}.js").read_text("utf-8")
    if not source.isascii() or "</script" in source.lower():
        # Spliced as bytes into documents of any ASCII-compatible encoding, and
        # a closing tag in it would end the script early.
        raise RuntimeError(f"bridge/{name}.js must be ASCII without a closing script tag")
    return source


def _assemble(variant: Variant) -> Bridge:
    parts = _PARTS[variant]
    hello = _HELLO if "core" in parts else ""
    source = _OPEN + "\n".join(_part(name) for name in parts) + hello + _CLOSE
    script = f"<script>{source}</script>".encode("ascii")
    viewer_frame = variant != "nested"
    dress = _COLOR_SCHEME + EMBED_SCROLLBARS if viewer_frame else b""
    digest = hashlib.sha256(dress + script).hexdigest()[:12]
    return Bridge(script=script, digest=digest, viewer_frame=viewer_frame)


_BRIDGES: dict[Variant, Bridge] = {variant: _assemble(variant) for variant in _PARTS}


def bridge_for(variant: Variant) -> Bridge:
    return _BRIDGES[variant]


def parse_inject(value: str | None) -> Inject | None:
    """The bridge ``?inject=`` asks for, or None for the bytes as they are.

    ``theme`` is what the read-only view was called before it carried the
    bridge, and addresses saved then still say it.
    """
    if value in ("view", "theme"):
        return "view"
    if value == "comments":
        return "comments"
    return None


# What a browser says it fetches a document inside a page for
# (``Sec-Fetch-Dest``): a frame, or an <object> or <embed> showing HTML.
_FRAME_DESTS = ("iframe", "frame", "object", "embed")


def variant_asked(inject: str | None, fetch_dest: str | None) -> Variant | None:
    """The bridge a live file is served with: what ``?inject=`` asks for, or
    ``nested`` for a file a page frames (``<iframe src="detail.html">``), which
    asks for none, and served as it is would run without the stand-ins an
    opaque origin needs, its loads never reaching the page's list.

    So an address with no ``inject`` has two bodies, and its answer varies on
    ``Sec-Fetch-Dest``: a download, a fetch of the file or the PDF render must
    never get the framed copy from the browser's cache, nor a frame the bytes
    as they are."""
    asked = parse_inject(inject)
    if asked is None and (fetch_dest or "").lower() in _FRAME_DESTS:
        return "nested"
    return asked


#: The types a browser parses as HTML, the only documents the bridge is
#: spliced into. XHTML is parsed as XML, which the bridge's script, holding
#: ``<`` and ``&&`` outside any CDATA section, would leave ill-formed.
_HTML_TYPES = frozenset({"text/html", "text/htm"})


def is_html(content_type: str) -> bool:
    return content_type.split(";", 1)[0].strip().lower() in _HTML_TYPES


async def bridged(document: bytes, bridge: Bridge) -> bytes:
    """*document* with *bridge* in its head, if it is UTF-8. The bridge is
    ASCII, but a document in another encoding (GBK, Shift-JIS) is served
    byte-faithful rather than risk a splice the browser reads as something
    else. Off the event loop, for the 25 MiB a version holds."""
    if not is_utf8(document):
        return document
    return await asyncio.to_thread(with_bridge, document, bridge)


def _declares_color_scheme(document: bytes) -> bool:
    """Whether a meta tag names the color scheme. A scan rather than one
    pattern: this runs on anyone's published bytes, and a ``[^>]*`` tried at
    each of a run of unclosed tags is quadratic in the document."""
    at = 0
    while (meta := _META.search(document, at)) is not None:
        close = document.find(b">", meta.end())
        if close < 0:
            return False
        if _NAMES_COLOR_SCHEME.search(document, meta.end(), close):
            return True
        at = close + 1
    return False


def _outside_comments(
    pattern: re.Pattern[bytes], document: bytes, end: int
) -> re.Match[bytes] | None:
    """The first match of *pattern* ahead of *end* that no comment holds. One
    pass, on the same grounds as :func:`_declares_color_scheme`."""
    at = 0
    while True:
        opened = document.find(_COMMENT_OPEN, at, end)
        match = pattern.search(document, at, opened if opened >= 0 else end)
        if match is not None or opened < 0:
            return match
        closed = _COMMENT_CLOSE.search(document, opened + 2, end)
        if closed is None:
            return None
        at = closed.end()


def with_bridge(document: bytes, bridge: Bridge) -> bytes:
    """*document* with the bridge as the first thing in its head.

    A document with no head tag gets it after its html tag or doctype, where
    the parser opens the head itself: put first, it would push the doctype
    out of place and the document into quirks mode. Only tags ahead of the
    first script, style, body or inert element and outside comments count, so
    a ``<head>`` written inside a script's string, a template or a comment is
    never taken for the document's: the bridge would land where nothing runs
    it.

    Up to the 25 MiB a version holds, so callers on the event loop hand it to
    a thread.
    """
    tag = bridge.script
    if bridge.viewer_frame:
        if not STYLES_OWN_SCROLLBAR.search(document):
            tag = EMBED_SCROLLBARS + tag
        if not _declares_color_scheme(document):
            tag = _COLOR_SCHEME + tag
    content = _outside_comments(_CONTENT, document, len(document))
    end = content.start() if content is not None else len(document)
    for pattern in (_HEAD, _HTML, _DOCTYPE):
        match = _outside_comments(pattern, document, end)
        close = document.find(b">", match.end(), end) if match is not None else -1
        if close >= 0:
            return document[: close + 1] + tag + document[close + 1 :]
    if document.startswith(_BOM):
        return _BOM + tag + document[len(_BOM) :]
    return tag + document
