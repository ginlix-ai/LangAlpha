"""Where an Edit's ``old_string`` lands in a file, and the result shape of an
edit that found nothing.

Every filesystem backend (the sandbox, the memory store, the server's routes)
resolves an edit here, inside its own locked read-modify-write, so the place
it replaces is decided against the same text it writes over. An exact match
decides it as it always has. Only when there is none, a misquote of dashes or
curly quotes alone that names exactly one place is resolved to the file's own
text there: models type a hyphen for an en dash, or straight quotes for curly
ones, far more often than they mean a different place.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TypedDict

NOT_FOUND = "not_found"

# Past this many characters a file is not folded or searched for the closest
# text: the search would cost more than the Read it saves.
SEARCH_MAX_CHARS = 256 * 1024

# One character for one, so an offset in folded text is the same offset in
# the text it was folded from. No-break spaces stay as they are: a note that
# says "only in dashes or quotes" must be true of every fold.
_FOLD = str.maketrans(
    {
        **dict.fromkeys("‐‑‒–—―−", "-"),
        **dict.fromkeys("‘’‚‛", "'"),
        **dict.fromkeys("“”„‟", '"'),
    }
)


class EditTextResult(TypedDict, total=False):
    """What ``aedit_text`` reports back.

    ``size`` is the character count of the file after the edit. It is here so a
    caller that has to judge the edited file against a size cap does not read
    the file back through the backend it just wrote through.

    ``folded`` is set when ``old_string`` matched only once dashes and quotes
    were folded (``resolve_edit``), so the caller can say so.

    An ``old_string`` the file does not hold comes back with ``code`` set to
    ``NOT_FOUND`` (``not_found``) and ``text`` the file's text it was looked
    for in, so the Edit tool can show the closest text without each backend
    searching on its own. ``error`` still words it for any other caller.
    """

    success: bool
    error: str
    message: str
    occurrences: int
    size: int
    folded: bool
    code: str
    text: str


def not_found(error: str, *, text: str) -> EditTextResult:
    """The result of an edit whose ``old_string`` is not in ``text``."""
    return {"success": False, "error": error, "code": NOT_FOUND, "text": text}


def fold(text: str) -> str:
    """``text`` with dash variants and curly quotes made plain, character
    for character."""
    return text.translate(_FOLD)


@dataclass(frozen=True, slots=True)
class Resolution:
    """What an edit replaces: ``old``, the file's own text, at
    ``occurrences`` places (0 when the file does not hold it). ``folded``:
    ``old`` is not the caller's ``old_string`` but the one place it matches
    once dashes and quotes are folded."""

    old: str
    occurrences: int
    folded: bool = False

    def apply(self, content: str, new_string: str) -> str:
        """``content`` with ``new_string`` in place of ``old``. Call it only
        on a resolution the backend accepts: one place, or several under
        ``replace_all``, where every one is replaced."""
        return content.replace(self.old, new_string, self.occurrences)


def resolve_edit(content: str, old_string: str) -> Resolution:
    """Where ``old_string`` lands in ``content``.

    The exact count decides first, as it always has: one place, several
    (all replaced under ``replace_all``, refused by the backend without it),
    or none. Only with none, and a file within ``SEARCH_MAX_CHARS`` no
    shorter than ``old_string``, a fold of dashes and quotes that matches
    exactly one place (an overlapping second match counts) resolves to the
    file's text there, so a fold never touches more than one place,
    ``replace_all`` or not.
    """
    occurrences = content.count(old_string)
    if (
        occurrences
        or not old_string
        or len(content) > SEARCH_MAX_CHARS
        or len(old_string) > len(content)
    ):
        return Resolution(old_string, occurrences)
    folded_old = fold(old_string)
    folded_content = fold(content)
    at = folded_content.find(folded_old)
    if at < 0 or folded_content.find(folded_old, at + 1) >= 0:
        return Resolution(old_string, 0)
    return Resolution(content[at : at + len(old_string)], 1, folded=True)
