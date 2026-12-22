"""A misspelt word gives way to the nearest one the reader's searches can
find, and to nothing when none is near."""

from unittest.mock import AsyncMock

import psycopg
import pytest

from src.server.database.search import vocabulary
from src.server.database.search.scope import Scope
from src.server.database.search.vocabulary import Word
from src.server.services.search.spelling import corrected, nearest

SCOPE = Scope("u")


def _words(**uses: int) -> list[Word]:
    return [Word(word, n) for word, n in uses.items()]


@pytest.mark.parametrize(
    ("typed", "found"),
    [
        ("earnigns", "earnings"),  # two letters swapped, one edit
        ("semicondctr", "semiconductor"),  # two missing, a long word
        ("nvdia", "nvidia"),
        ("teh", "the"),
        ("zqxwvjk", None),
    ],
)
def test_the_nearest_word_within_reach(typed, found):
    among = _words(earnings=9, semiconductor=4, nvidia=7, the=90)
    assert nearest(typed, among) == found


def test_a_short_word_reaches_one_edit_and_a_long_one_two():
    among = _words(gross=3, margins=3)
    assert nearest("grss", among) == "gross"
    assert nearest("grs", among) is None
    assert nearest("mrgns", among) is None  # five letters, two edits
    assert nearest("mrgins", _words(margin=3)) == "margin"  # six letters, two edits


def test_the_nearer_wins_then_the_commoner():
    assert nearest("marginz", _words(margin=1, margins=2, marginal=50)) == "margins"
    assert nearest("marginz", _words(marginx=2, margins=30)) == "margins"


@pytest.fixture
def held(monkeypatch):
    """The words the reader can find; ``absent`` and ``words`` over them."""

    def hold(**uses: int) -> None:
        found = _words(**uses)

        async def absent(_scope, words):
            return [w for w in words if not any(w in f.word for f in found)]

        async def words(_scope, *, shortest, longest):
            return [f for f in found if shortest <= len(f.word) <= longest]

        monkeypatch.setattr(vocabulary, "absent", absent)
        monkeypatch.setattr(vocabulary, "words", words)

    return hold


@pytest.mark.asyncio
async def test_only_the_misspelt_words_change(held):
    held(nvda=9, earnings=5, margin=4)
    assert await corrected("nvda earnigns 2026", SCOPE) == "nvda earnings 2026"
    # Written as it was typed, and what is no Latin word stays.
    assert await corrected("NVDA EARNIGNS", SCOPE) == "NVDA EARNINGS"
    assert await corrected("英伟达 Earnigns, marign", SCOPE) == "英伟达 Earnings, margin"


@pytest.mark.asyncio
async def test_nothing_to_put_right(held):
    held(nvda=9, earnings=5)
    assert await corrected("nvda earnings", SCOPE) is None
    # Part of a word is a match, as the search takes it.
    assert await corrected("earn", SCOPE) is None
    # One word with nothing near it: the rest would find nothing anyway.
    assert await corrected("earnigns zqxwvjk", SCOPE) is None
    # Two letters, a number and an id are never words.
    assert await corrected("nv 2026 q3earnigns a_marign", SCOPE) is None
    # Nor is a run of letters longer than any word, whole or in part.
    held(**{"a" * 41: 1, "a" * 40: 1})
    assert await corrected("a" * 40 + "bb", SCOPE) is None


@pytest.mark.asyncio
async def test_words_too_slow_to_read_correct_nothing(held, monkeypatch):
    held(earnings=5)
    monkeypatch.setattr(
        vocabulary, "words", AsyncMock(side_effect=psycopg.errors.QueryCanceled())
    )
    assert await corrected("earnigns", SCOPE) is None
