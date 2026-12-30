"""The pure half of search: terms, snippets, excerpts, match ranges and page
cursors.

Every offset handed to a client is in UTF-16 code units, the unit a
JavaScript string is indexed in, so the palette can slice a title or a
snippet by them as they come; an emoji counts two.
"""

from __future__ import annotations

import base64
import binascii
import json
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, get_args

from src.server.database.search.sql import is_word_start

MAX_QUERY_CHARS = 200
MAX_TERMS = 8
SNIPPET_CHARS = 160
# How far a cut may move to land on a space rather than inside a word.
_WORD_SLACK = 20
# Characters of context kept before the first match, at most: few enough that
# the match still shows in the palette's narrow row, beside the preview.
_LEAD = 24
# Raw characters either side of the first match that a snippet is cut from:
# room for its lead and width once markup is cleaned away, and all the
# cleanup's patterns ever read, so a 32K answer costs what a short one does.
_WINDOW = 1000

Kind = Literal["threads", "turns", "files"]


def split_terms(q: str) -> list[str]:
    """The query's whitespace-separated terms, each once whatever its case,
    in order, at most ``MAX_TERMS``."""
    seen: set[str] = set()
    terms: list[str] = []
    for term in q.split():
        key = term.casefold()
        if key not in seen:
            seen.add(key)
            terms.append(term)
    return terms[:MAX_TERMS]


def phrase_of(q: str) -> str | None:
    """The query's words as typed, for one of several."""
    words = q.split()
    return " ".join(words) if len(words) > 1 else None


def _term_regex(term: str) -> str:
    """The term, or a phrase, as the search matched it: anywhere, or at a
    word's start."""
    body = re.escape(term)
    return rf"(?<!\w){body}" if is_word_start(term) else body


# Bounded on both sides: an unclosed ``[a](`` repeated would otherwise make
# each match scan to the end of the text, quadratic over a long one.
_IMAGE = re.compile(r"!\[([^\]\n]{0,512})\]\([^)\n]{0,2048}\)")
_LINK = re.compile(r"\[([^\]\n]{1,512})\]\([^)\n]{0,2048}\)")
_HEADING = re.compile(r"^[ \t]{0,3}#{1,6}[ \t]+", re.MULTILINE)
_SPACE = re.compile(r"\s+")


def clean_markdown(text: str) -> str:
    """``text`` as a line of prose: links and images by their text, without
    bold markers, heading marks or backticks, its whitespace collapsed."""
    text = _IMAGE.sub(r"\1", text)
    text = _LINK.sub(r"\1", text)
    text = _HEADING.sub("", text)
    text = text.replace("**", "").replace("`", "")
    return _SPACE.sub(" ", text).strip()


def _term_spans(text: str, terms: list[str]) -> list[tuple[int, int]]:
    """Every occurrence of every term, case-insensitively, merged where they
    overlap, in code points."""
    spans = sorted(
        m.span()
        for term in terms
        if term
        for m in re.finditer(_term_regex(term), text, re.IGNORECASE)
    )
    merged: list[tuple[int, int]] = []
    for start, end in spans:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def _utf16(text: str, index: int) -> int:
    return len(text[:index].encode("utf-16-le")) // 2


def match_ranges(text: str, terms: list[str]) -> list[list[int]]:
    """``[start, end)`` of each match of the terms in ``text``, in UTF-16
    code units."""
    return [
        [_utf16(text, start), _utf16(text, end)]
        for start, end in _term_spans(text, terms)
    ]


# Windows a snippet tries, each after the last, for a match the cleaned
# text still shows, before it shows the first one's raw markdown.
_MAX_WINDOWS = 8


def _first_match(
    text: str, terms: list[str], start: int = 0, phrase: str | None = None
) -> int | None:
    """Where the first match at or after ``start`` begins: the phrase's when
    the text has it, else any term's."""

    def first(of: list[str]) -> int | None:
        return min(
            (
                m.start()
                for term in of
                if term
                and (m := re.compile(_term_regex(term), re.IGNORECASE).search(text, start))
            ),
            default=None,
        )

    if phrase and (at := first([phrase])) is not None:
        return at
    return first(terms)


def _window(text: str, at: int) -> tuple[str, bool, bool]:
    """The ``_WINDOW`` characters either side of ``at``, and whether text
    was cut before and after them."""
    lo, hi = max(0, at - _WINDOW), min(len(text), at + _WINDOW)
    return text[lo:hi], lo > 0, hi < len(text)


def snippet(
    text: str, terms: list[str], phrase: str | None = None, width: int = SNIPPET_CHARS
) -> tuple[str, list[list[int]]]:
    """About ``width`` characters of ``text`` around its first match, the
    phrase's when the text has it, cut at spaces where one is near, with
    ``…`` where text was cut away, and the matches in it. The text is cleaned
    of markdown first, so the ranges are into what is shown. Only the
    ``_WINDOW`` characters either side of a match are read past finding it: a
    window whose match only the markup held (a link's address) gives way to
    the next match past it, and when none of ``_MAX_WINDOWS`` shows one, the
    first is shown uncleaned."""
    at = _first_match(text, terms, phrase=phrase)
    first = _window(text, at or 0)
    window, cut_before, cut_after = first
    shown = clean_markdown(window)
    spans = _term_spans(shown, terms)
    tried = 1
    while not spans and at is not None and tried < _MAX_WINDOWS:
        at = _first_match(text, terms, min(len(text), at + _WINDOW), phrase)
        if at is None:
            break
        tried += 1
        window, cut_before, cut_after = _window(text, at)
        shown = clean_markdown(window)
        spans = _term_spans(shown, terms)
    if not spans:
        window, cut_before, cut_after = first
        shown = clean_markdown(window)
        raw = _SPACE.sub(" ", window).strip()
        if raw_spans := _term_spans(raw, terms):
            shown, spans = raw, raw_spans
    pos, end_of_match = spans[0] if spans else (0, 0)
    if phrase and (whole := _term_spans(shown, [phrase])):
        pos, end_of_match = whole[0]

    if len(shown) <= width:
        start, end = 0, len(shown)
    else:
        lead = max(0, min(_LEAD, (width - (end_of_match - pos)) // 3))
        start = max(0, pos - lead)
        end = min(len(shown), start + width)
        start = max(0, min(start, end - width))
        if start > 0:
            space = shown.find(" ", start, min(pos, start + _WORD_SLACK))
            if space != -1:
                start = space + 1
        if end < len(shown):
            space = shown.rfind(" ", max(end_of_match, end - _WORD_SLACK), end)
            if space != -1:
                end = space

    cut = shown[start:end]
    out = (
        ("…" if start > 0 or cut_before else "")
        + cut
        + ("…" if end < len(shown) or cut_after else "")
    )
    return out, match_ranges(out, terms)


_FENCE = re.compile(r"^[ \t]*(`{3,}|~{3,})(.*)$", re.MULTILINE)
_PARAGRAPH = re.compile(r"\n[ \t]*\n+")
# How far before the window a code block may open and be shown whole.
_FENCE_SLACK = 500


def _open_fence(text: str, at: int) -> re.Match[str] | None:
    """The line that opened the code block ``at`` is inside, if it is in one."""
    opened: re.Match[str] | None = None
    for line in _FENCE.finditer(text):
        if line.start() >= at:
            break
        mark, rest = line.groups()
        if opened is None:
            # A backtick after the opening ones makes the line inline code.
            if mark[0] == "~" or "`" not in rest:
                opened = line
        elif mark.startswith(opened[1]) and not rest.strip():
            opened = None
    return opened


def _opening(text: str, lo: int, at: int) -> int:
    """Where a window that may start from ``lo`` on and must hold ``at``
    starts: the first paragraph there, else the first line, else a word."""
    if paragraph := _PARAGRAPH.search(text, max(0, lo - 2), at):
        return paragraph.end()
    for mark in ("\n", " "):
        if (cut := text.find(mark, max(0, lo - 1), at)) != -1:
            return cut + 1
    return lo


def excerpt(text: str, terms: list[str], phrase: str | None = None, *, width: int) -> str:
    """``width`` characters of ``text``, Markdown as written, around its first
    match as :func:`snippet` finds it: the head when that holds the match in
    its first half, or when nothing matches. It opens where a paragraph or a
    line does and never inside a code block, whose opening line is taken in
    or written again; ``…`` stands where text was cut."""
    if len(text) <= width:
        return text
    at = _first_match(text, terms, phrase=phrase) or 0
    if at <= width // 2:
        return text[:width] + "…"
    start = _opening(text, at - width // 2, at)
    opener = ""
    if (fence := _open_fence(text, start)) is not None:
        if start - fence.start() <= _FENCE_SLACK:
            start = fence.start()
        else:
            opener = fence[0] + "\n"
    end = min(len(text), start + width)
    if end < len(text):
        space = text.rfind(" ", max(at, end - _WORD_SLACK), end)
        end = space if space > at else end
    # On a line of its own unless the window opens inside one, so what the
    # window opens on (a heading, a list, the fence) still reads as itself.
    whole_line = opener or text[start - 1 : start] in ("", "\n")
    return (
        ("…" + ("\n\n" if whole_line else "") if start > 0 else "")
        + opener
        + text[start:end]
        + ("…" if end < len(text) else "")
    )


@dataclass(frozen=True)
class Cursor:
    """Where a page ended: its kind and the last row's sort key, in JSON
    values (a time as ISO 8601). Opaque to a client."""

    kind: Kind
    key: tuple[Any, ...]


def encode_cursor(cursor: Cursor) -> str:
    raw = json.dumps(
        {"k": cursor.kind, "key": cursor.key},
        separators=(",", ":"),
        default=_json_value,
    ).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _json_value(value: object) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"{type(value).__name__} is not a key value")


def decode_cursor(value: str) -> Cursor:
    """The cursor a page handed out; ValueError for anything else. Its key's
    values are checked by the read it pages."""
    try:
        raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
        payload = json.loads(raw)
    except (binascii.Error, ValueError, UnicodeDecodeError) as e:
        raise ValueError("malformed cursor") from e
    if not isinstance(payload, dict):
        raise ValueError("malformed cursor")
    kind, key = payload.get("k"), payload.get("key")
    if kind not in get_args(Kind) or not isinstance(key, list):
        raise ValueError("malformed cursor")
    return Cursor(kind, tuple(key))
