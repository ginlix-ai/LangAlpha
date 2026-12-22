"""What a hit says it is, and a query put right when it finds nothing."""

from datetime import datetime, timezone
from unittest.mock import AsyncMock

import psycopg
import pytest

from src.server.database.search import read
from src.server.services.search import query, spelling

pytestmark = pytest.mark.asyncio

AT = datetime(2026, 12, 21, tzinfo=timezone.utc)
THREAD = "6f1c2a3e-0000-4000-8000-000000000001"


def _match(**fields) -> read.TurnMatch:
    return read.TurnMatch(**{
        "thread_id": THREAD,
        "thread_title": "Chip desk",
        "workspace_id": "6f1c2a3e-0000-4000-8000-0000000000ff",
        "workspace_name": "Semis",
        "turn_index": 0,
        "turn_at": AT,
        "in_user": False,
        "text": "gross margin fell",
        "is_pinned": False,
        "has_title": True,
        **fields,
    })


@pytest.fixture
def finds(monkeypatch):
    """The three reads, each finding what a test gives a query's first term."""
    found: dict[str, list[read.TurnMatch]] = {}
    asked: list[dict] = []

    async def search_turns(scope, terms, **given):
        asked.append({"terms": terms, "scope": scope, **given})
        return found.get(terms[0], [])

    monkeypatch.setattr(query.db, "search_turns", search_turns)
    monkeypatch.setattr(query.db, "search_threads", AsyncMock(return_value=[]))
    monkeypatch.setattr(query.db, "search_files", AsyncMock(return_value=[]))
    return found, asked


@pytest.fixture
def corrected(monkeypatch):
    mock = AsyncMock(return_value=None)
    monkeypatch.setattr(spelling, "corrected", mock)
    return mock


async def test_each_source_names_what_opens_it(finds):
    found, _ = finds
    found["gross"] = [
        _match(),
        _match(source="task", item="q7dGHQ", task_name="Read the filings"),
        _match(source="post", item="p-1", by_another=True, author="Bo Bell"),
        _match(source="post", item="c-1", parent_post_id="p-1", in_user=True),
        _match(side_chat_of="parent", live=False),
    ]
    turn, task, post, comment, side = (await query.search("u", "gross", kinds=["turns"], limit=9)).turns

    assert (turn.source, turn.task_id, turn.post_id, turn.archived) == ("turn", None, None, False)
    assert (task.source, task.task_id, task.task_name) == ("task", "q7dGHQ", "Read the filings")
    assert (post.source, post.post_id, post.comment_id, post.author.name) == ("post", "p-1", None, "Bo Bell")
    # A comment is opened from its message, which the chat's page can reach.
    assert (comment.post_id, comment.comment_id, comment.side, comment.author) == (
        "p-1", "c-1", "user", None,
    )
    assert (side.side_chat_of, side.archived) == ("parent", True)


async def test_an_empty_first_page_is_searched_again_put_right(finds, corrected):
    found, asked = finds
    found["earnings"] = [_match(text="earnings call")]
    corrected.return_value = "earnings call"

    answer = await query.search("u", "earnigns call", kinds=["turns"], limit=9, since=AT)

    assert answer.corrected == "earnings call"
    assert answer.turns[0].matches == [[0, 8], [9, 13]]
    # The second search is the first with other words: same dates, same place.
    assert [a["terms"] for a in asked] == [["earnigns", "call"], ["earnings", "call"]]
    assert asked[0]["scope"] == asked[1]["scope"] and asked[0]["scope"].since == AT


async def test_a_query_is_put_right_only_when_that_helps(finds, corrected, monkeypatch):
    found, _ = finds
    corrected.return_value = "earnings"
    # The corrected query finds nothing either.
    assert (await query.search("u", "earnigns", kinds=["turns"], limit=9)).corrected is None

    # It would, but is longer than a query may be, so no next page could ask it.
    corrected.return_value = "earnings " * 25
    found["earnings"] = [_match()]
    assert (await query.search("u", "earnigns", kinds=["turns"], limit=9)).corrected is None
    del found["earnings"]

    corrected.reset_mock()
    found["gross"] = [_match()]
    assert (await query.search("u", "gross", kinds=["turns"], limit=9)).corrected is None
    # An empty later page is the end of the results, and one kind timing out
    # says nothing of whether the words are there.
    cursor = query.encode_cursor(query.Cursor("turns", _match().key))
    await query.search("u", "earnigns", kinds=["turns"], limit=9, cursor=cursor)
    monkeypatch.setattr(
        query.db, "search_files", AsyncMock(side_effect=psycopg.errors.QueryCanceled())
    )
    await query.search("u", "earnigns", kinds=["turns", "files"], limit=9)
    corrected.assert_not_awaited()
