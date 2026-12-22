"""A query that found nothing, with the words it seems to misspell put right.

A word is misspelt when it is found nowhere the reader's search looks, and it
is put right by the nearest word there: one edit away for a word of up to
five letters, two for a longer one, where two letters swapped are one edit,
and the commoner of two as near. The palette then says which words it
searched, and its marks and the jump work on them as on any query.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Sequence

import psycopg

from src.server.database.search import vocabulary
from src.server.database.search.scope import Scope
from src.server.database.search.vocabulary import Word

logger = logging.getLogger(__name__)

_LATIN = "A-Za-zÀ-ÖØ-öø-ɏ"
_SHORTEST = 3
# Past the longest words people write; what an edit count costs grows with the
# square of the length.
_LONGEST = 40
# A word of those lengths, never part of an id or a number.
_WORD = re.compile(
    rf"(?<![0-9_{_LATIN}])[{_LATIN}]{{{_SHORTEST},{_LONGEST}}}+(?![0-9_{_LATIN}])"
)
_ONE_EDIT_UP_TO = 5


def _reach(word: str) -> int:
    return 1 if len(word) <= _ONE_EDIT_UP_TO else 2


def _edits(a: str, b: str, most: int) -> int:
    """The edits between two words (insert, delete, replace, swap two
    neighbours), or more than ``most`` once they are past it."""
    before: list[int] = []
    row = list(range(len(b) + 1))
    for i, x in enumerate(a, 1):
        last, before, row = before, row, [i]
        for j, y in enumerate(b, 1):
            edits = min(before[j] + 1, row[j - 1] + 1, before[j - 1] + (x != y))
            if i > 1 and j > 1 and x == b[j - 2] and a[i - 2] == y:
                edits = min(edits, last[j - 2] + 1)
            row.append(edits)
        if min(row) > most and min(before) > most:
            return most + 1
    return row[-1]


def nearest(word: str, among: Sequence[Word]) -> str | None:
    """The word of ``among`` nearest to ``word``, the commoner of two as
    near; None when none is within reach."""
    most, letters = _reach(word), set(word)
    best: tuple[int, int, str] | None = None
    for found in among:
        other = found.word
        # An edit changes the length by one at most and the letters used by
        # two, which rules nearly every word out unread.
        if abs(len(other) - len(word)) > most or len(letters ^ set(other)) > 2 * most:
            continue
        edits = _edits(word, other, most)
        if edits <= most and (best is None or (edits, -found.uses, other) < best):
            best = (edits, -found.uses, other)
    return best[2] if best else None


def _put_right(misspelt: Sequence[str], among: Sequence[Word]) -> dict[str, str] | None:
    """Each word's nearest; None when one has none."""
    right: dict[str, str] = {}
    for word in misspelt:
        if (near := nearest(word, among)) is None:
            return None
        right[word] = near
    return right


def _cased(word: str, like: str) -> str:
    if like.isupper():
        return word.upper()
    return word.capitalize() if like.istitle() else word


async def corrected(q: str, scope: Scope) -> str | None:
    """``q`` with each misspelt word put right; None when it has none, or one
    with no word near it, which would find nothing whatever the others say."""
    typed = list(dict.fromkeys(m[0].lower() for m in _WORD.finditer(q)))
    if not typed:
        return None
    try:
        misspelt = await vocabulary.absent(scope, typed)
        if not misspelt:
            return None
        among = await vocabulary.words(
            scope,
            shortest=max(_SHORTEST, min(len(w) - _reach(w) for w in misspelt)),
            longest=max(len(w) + _reach(w) for w in misspelt),
        )
    except psycopg.errors.QueryCanceled:
        logger.info("[SEARCH] no correction: the words took too long to read")
        return None
    # Tens of thousands of words to go through, with other requests waiting.
    if (right := await asyncio.to_thread(_put_right, misspelt, among)) is None:
        return None

    def fixed(m: re.Match[str]) -> str:
        near = right.get(m[0].lower())
        return _cased(near, m[0]) if near else m[0]

    return _WORD.sub(fixed, q)
