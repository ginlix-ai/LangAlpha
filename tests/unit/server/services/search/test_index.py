"""A turn's text is written as a TEXT column takes it, so one bad turn never
fails the statement that writes its whole thread."""

import pytest

from src.server.services.search.index import MAX_CHARS, _clean


def test_half_a_surrogate_pair_and_nul_are_replaced_and_pairs_kept():
    assert _clean("a\x00b\ud83dc 🚀") == "ab�c 🚀"
    assert _clean("🚀").encode("utf-8") == "🚀".encode("utf-8")


def test_capped_in_characters():
    assert len(_clean("x" * (MAX_CHARS + 5))) == MAX_CHARS
    assert _clean(None) == ""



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
