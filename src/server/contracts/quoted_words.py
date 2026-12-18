"""Whether words a member selected to quote are in the post they quote.

A bot's post is markdown and the browser sends the words as the reader saw
them rendered, so the two are compared on letters and digits, case folded,
after dropping what markdown writes but a reader never sees: link targets,
pictures, the numbers of an ordered list, a task's box, a code fence's
line, a reference link's definition. A figure keeps its marks (the point,
comma or dash between two digits, the sign or point before the first), since a quote
is stored in its sender's spelling under the writer's name and ``$10.00``
must not pass for ``$1,000``. Pure, so it can run under the
writer's locks (``database.thread_posts.write_post``).
"""

from __future__ import annotations

import html
import re

# One level of parentheses inside a link's target, as in a wiki URL.
_TARGET = r"\((?:[^()\n]|\([^()\n]*\))*\)"
_PICTURE = re.compile(r"!\[[^\]\n]*\]" + _TARGET)
_LINK = re.compile(r"\[([^\]\n]*)\]" + _TARGET)
_REFERENCE_LINK = re.compile(r"\[([^\]\n]*)\]\[[^\]\n]*\]")
_DEFINITION = re.compile(r"^ {0,3}\[[^\]\n]+\]:[^\n]*$", re.M)
_FENCE = re.compile(r"^ {0,3}(?:```|~~~)[^\n]*$", re.M)
_ORDERED = re.compile(r"^\s*\d{1,9}[.)](?=\s)", re.M)
_TASK = re.compile(r"^(\s*(?:[-*+]|\d{1,9}[.)])\s+)\[[ xX]\]", re.M)
_AUTOLINK = re.compile(r"<((?:https?|mailto):[^>\s]*)>")
_ESCAPED = re.compile(r"\\([!-/:-@\[-`{-~])")
# Read on the case-folded text, where a mark between two digits, or a sign
# opening a figure, is part of the figure.
_FIGURE_MARK = re.compile(
    r"(?<=\d)[.,:/\-\u2212](?=\d)"
    # A sign before the figure, its currency symbol between them or not.
    r"|(?<![^\W_])[+\-\u2212](?=[$\u00a3\u00a5\u20ac]?\.?\d)"
    # A point that opens the figure.
    r"|(?<!\d)\.(?=\d)"
)
_KEPT = "\x00"


def fold(text: str) -> str:
    """``text`` as quotes are compared: markdown's hidden parts dropped,
    then letters, digits and a figure's marks, case folded."""
    text = html.unescape(text)
    text = _FENCE.sub("", text)
    text = _DEFINITION.sub("", text)
    text = _TASK.sub(r"\1", text)
    text = _ORDERED.sub("", text)
    text = _PICTURE.sub("", text)
    text = _LINK.sub(r"\1", text)
    text = _REFERENCE_LINK.sub(r"\1", text)
    text = _AUTOLINK.sub(r"\1", text)
    text = _ESCAPED.sub(r"\1", text).replace(_KEPT, "")
    text = _FIGURE_MARK.sub(lambda m: _KEPT + m.group(), text.casefold())
    out, keep = [], False
    for ch in text:
        if keep or ch.isalnum():
            out.append(ch)
        keep = ch == _KEPT
    return "".join(out)


def words_in(selected: str, original: str) -> bool:
    """Whether ``selected`` is in ``original`` as :func:`fold` reads both.
    A selection of no letters or digits is in nothing, so it never stands
    for a quote."""
    words = fold(selected)
    return bool(words) and words in fold(original)
