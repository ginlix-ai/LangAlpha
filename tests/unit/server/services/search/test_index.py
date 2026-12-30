"""A turn's text is written as a TEXT column takes it, so one bad turn never
fails the statement that writes its whole thread."""

import pytest

from src.server.services.search.index import MAX_CHARS, clean_text


def test_half_a_surrogate_pair_and_nul_are_replaced_and_pairs_kept():
    assert clean_text("a\x00b\ud83dc 🚀") == "ab�c 🚀"
    assert clean_text("🚀").encode("utf-8") == "🚀".encode("utf-8")


def test_capped_in_characters():
    assert len(clean_text("x" * (MAX_CHARS + 5))) == MAX_CHARS
    assert clean_text(None) == ""


def test_a_long_quote_loses_its_end_not_what_the_person_typed_after_it():
    sent = '<quote source="msg:1">' + "q" * MAX_CHARS + "</quote>\n<reply>Ship it</reply>"
    kept = clean_text(sent)
    assert len(kept) == MAX_CHARS
    assert kept.endswith("q</quote>\n<reply>Ship it</reply>")
    # What the person typed between two quotes stays too.
    two = ('<quote source="msg:1">' + "q" * MAX_CHARS + "</quote>\n<reply>" + "m" * 200 + "</reply>"
           + '<quote source="msg:2">' + "p" * 50 + "</quote>")
    kept = clean_text(two)
    assert len(kept) <= MAX_CHARS and "m" * 200 + '</reply><quote source="msg:2">' in kept
    assert kept.endswith("p</quote>")
    # Typed words longer than the cap are what is cut, after every passage.
    long = '<quote source="msg:1">' + "q" * MAX_CHARS + "</quote>\n<reply>" + "r" * MAX_CHARS + "</reply>"
    kept = clean_text(long)
    assert len(kept) == MAX_CHARS
    assert kept.startswith('<quote source="msg:1"></quote>') and kept.endswith("r")


def test_an_opener_whose_source_does_not_close_the_tag_quotes_nothing():
    sent = '<quote source="a" x>KEEP-ME<quote source="b">' + "q" * MAX_CHARS + "</quote>" + "r" * MAX_CHARS
    assert clean_text(sent).startswith('<quote source="a" x>KEEP-ME<quote source="b"></quote>r')


def test_a_quote_that_opens_inside_a_broken_source_is_still_a_quote():
    sent = '<quote source="bad <quote source="real">' + "q" * MAX_CHARS + "</quote> MINE"
    assert clean_text(sent).endswith("</quote> MINE")


def test_a_quote_in_a_code_fence_the_person_typed_is_kept_whole():
    example = '```\n<quote source="m">' + "e" * 100 + "</quote>\n```"
    sent = example + '<quote source="real">' + "q" * MAX_CHARS + "</quote> MINE"
    kept = clean_text(sent)
    assert kept.startswith(example)
    assert kept.endswith("</quote> MINE")


def test_a_quote_tag_in_the_persons_reply_is_their_words():
    reply = '<reply>see <quote source="x">' + "r" * 100 + "</quote></reply>"
    sent = '<quote source="m">hi</quote>' + reply + '<quote source="real">' + "q" * MAX_CHARS + "</quote> MINE"
    kept = clean_text(sent)
    assert reply in kept
    assert kept.endswith("</quote> MINE")


def test_openers_with_no_close_are_read_once():
    # A quote pattern scanning to the end from each opener took half a minute here.
    sent = '<quote source="a">' * 20_000
    assert clean_text(sent) == sent[:MAX_CHARS]



@pytest.mark.asyncio
async def test_a_turn_is_indexed_with_its_reply():
    """A bot turn that posted is found by its messages, not its closing
    line, as the chat shows it."""
    from datetime import UTC, datetime
    from unittest.mock import AsyncMock, patch

    from src.server.database.search import index as db
    from src.server.services.history.committed import CommittedTexts
    from src.server.services.search import index as search_index

    source = db.TurnSource(
        turn_index=1,
        response_id="r-1",
        user_text="17% of 2,340?",
        query_type="initial",
        turn_at=datetime.now(UTC),
    )
    read = CommittedTexts({"r-1": "397.8"}, frozenset())
    with patch.object(db, "turns_to_index", AsyncMock(return_value=([source], None))), patch(
        "src.server.services.history.committed.read_committed_texts",
        AsyncMock(return_value=read),
    ), patch.object(db, "write_turns", AsyncMock(return_value=1)) as write:
        await search_index.index_turns("t-1", newest=2)
    assert [row.answer_text for row in write.await_args.args[1]] == ["397.8"]


@pytest.mark.asyncio
async def test_a_turn_the_chat_draws_nothing_of_is_indexed_with_no_answer():
    """Regression: a bot's wake turn that posted nothing is stamped silent,
    and the chat shows none of its prose, so search finds none of it."""
    from datetime import UTC, datetime
    from unittest.mock import AsyncMock, patch

    from src.server.database.search import index as db
    from src.server.services.history.committed import CommittedTexts
    from src.server.services.search import index as search_index

    at = datetime.now(UTC)
    sources = [
        db.TurnSource(2, "r-2", "", "wakeup", at, status="completed", stamps={"posted_nothing": True}),
        db.TurnSource(1, "r-1", "", "wakeup", at, status="cancelled", stamps={"posted_nothing": True}),
    ]
    read = AsyncMock(return_value=CommittedTexts({"r-1": "Stopped mid-check.", "r-2": "Nothing new."}, frozenset()))
    with patch.object(db, "turns_to_index", AsyncMock(return_value=(sources, None))), patch(
        "src.server.services.history.committed.read_committed_texts", read
    ), patch.object(db, "write_turns", AsyncMock(return_value=2)) as write:
        await search_index.index_turns("t-1", newest=2)
    assert [row.answer_text for row in write.await_args.args[1]] == ["", "Stopped mid-check."]
    # The silent turn's text is never read.
    assert list(read.await_args.args[1]) == ["r-1"]
