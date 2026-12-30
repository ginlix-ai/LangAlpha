"""Inset scrollbars for framed documents. Match web/src/styles/tokens.css."""

import re

# WebKit rules merge property by property. Our 3px inset on each side of
# a document's own 6px scrollbar would erase its thumb. Standard scrollbar
# properties override the whole style and can safely coexist with it.
STYLES_OWN_SCROLLBAR = re.compile(rb"-webkit-scrollbar", re.IGNORECASE)

_STYLE = (
    b"<style>@media (forced-colors:none){"
    b"::-webkit-scrollbar{width:10px;height:10px}"
    b"::-webkit-scrollbar-track{background:transparent;margin:4px}"
    b"::-webkit-scrollbar-thumb{background-color:%s;"
    b"background-clip:padding-box;border:3px solid transparent;border-radius:5px}"
    b"::-webkit-scrollbar-thumb:hover,::-webkit-scrollbar-thumb:active{background-color:%s}"
    b"}</style>"
)

# Filings never receive a theme. The same fixed grays cover a viewer's
# first paint before the bridge receives the app palette.
_THUMB = b"rgba(128,128,128,.45)"
_ACTIVE = b"rgba(128,128,128,.7)"
FILING_SCROLLBARS = _STYLE % (_THUMB, _ACTIVE)
EMBED_SCROLLBARS = _STYLE % (
    b"var(--color-border-elevated,%s)" % _THUMB,
    b"var(--color-text-tertiary,%s)" % _ACTIVE,
)
