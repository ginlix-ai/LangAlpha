"""A post as the app reads it (``models/thread_post.py``): the bots a
member's post calls each name their owner, since two people's bots may share a
name and a handle."""

from __future__ import annotations

from datetime import datetime, timezone

from src.server.models.thread_post import thread_post

BOT = "33333333-3333-4333-8333-333333333333"
REX = "55555555-5555-4555-8555-555555555555"


def _called(bot_id: str = BOT, name: str = "Ada", handle: str = "ada", **overrides) -> dict:
    """One of a row's ``to_bots``, as ``_TO_BOTS`` reads it."""
    return {"bot_id": bot_id, "name": name, "handle": handle, "owner_id": "u-bo",
            "owner_name": "Bo Bennett", "look": None, **overrides}


def _row(**overrides) -> dict:
    row = {
        "post_id": "44444444-4444-4444-8444-444444444444", "post_seq": 12, "number": 7,
        "thread_id": "11111111-1111-4111-8111-111111111111",
        "author_kind": "member", "user_id": "u-bo", "user_name": "Bo Bennett",
        "bot_id": None, "bot_name": None, "bot_handle": None,
        "to_bots": [_called()],
        "text": "hi", "created_at": datetime.now(timezone.utc),
    }
    row.update(overrides)
    return row


def test_the_called_bot_names_its_owner():
    post = thread_post(_row()).model_dump(mode="json")
    assert post["to_bots"] == [{
        "bot_id": BOT, "name": "Ada", "handle": "ada",
        "owner": {"user_id": "u-bo", "name": "Bo Bennett", "kind": "person", "home_workspace": None},
        "avatar": None,
    }]


def test_a_post_names_every_bot_it_calls_in_its_order():
    post = thread_post(_row(to_bots=[_called(REX, "Rex", "rex"), _called()]))
    assert [b.handle for b in post.to_bots] == ["rex", "ada"]


def test_to_bot_is_still_sent_as_the_first_called_for_pages_loaded_before_to_bots():
    post = thread_post(_row(to_bots=[_called(REX, "Rex", "rex"), _called()]))
    assert post.to_bot == post.to_bots[0]
    assert post.model_dump(mode="json")["to_bot"]["handle"] == "rex"
    assert thread_post(_row(to_bots=[])).to_bot is None


def test_an_owner_with_no_name_is_named_by_id_alone():
    post = thread_post(_row(to_bots=[_called(owner_name=None)]))
    (bot,) = post.to_bots
    assert bot.owner is not None
    assert (bot.owner.user_id, bot.owner.name) == ("u-bo", None)


def test_a_deleted_bot_is_no_called_bot_at_all():
    assert thread_post(_row(to_bots=[])).to_bots == []
    assert thread_post(_row(to_bots=[_called(name=None)])).to_bots == []


def test_a_bots_own_post_calls_no_bot():
    post = thread_post(_row(author_kind="bot", bot_id=BOT, bot_name="Ada", bot_handle="ada",
                            to_bots=[]))
    assert post.to_bots == []
    assert post.author.owner_name == "Bo Bennett"


PHOTO = {"kind": "photo", "url": "https://example.com/ada.png"}


def test_every_bot_a_post_names_carries_its_owners_look():
    """The bot that wrote it, the one it calls, a quoted bot and a comment's
    bot writer each carry the look as their owner set it, so every reader
    draws them alike."""
    post = thread_post(
        _row(author_kind="bot", bot_id=BOT, bot_name="Ada", bot_handle="ada", bot_look=PHOTO,
             to_bots=[_called(look=PHOTO)], quote_post_id="q-1", quote_text=None, quote_post_text="hi",
             quote_author_kind="bot", quote_user_id="u-bo", quote_bot_id=BOT,
             quote_bot_name="Ada", quote_bot_handle="ada", quote_bot_look=PHOTO),
        {"count": 1, "last_at": datetime.now(timezone.utc), "last_post_id": "c-1", "last_seq": 13,
         "people": [{"author_kind": "bot", "user_id": "u-bo", "bot_id": BOT, "bot_name": "Ada",
                     "bot_handle": "ada", "bot_look": PHOTO}]},
    ).model_dump(mode="json")
    assert post["author"]["bot_avatar"] == PHOTO
    assert post["to_bots"][0]["avatar"] == PHOTO
    assert post["quote"]["author"]["bot_avatar"] == PHOTO
    assert post["comments"]["people"][0]["bot_avatar"] == PHOTO


def test_a_member_and_a_deleted_bot_carry_no_look():
    member = thread_post(_row(bot_look=PHOTO))
    assert member.author.bot_avatar is None
    gone = thread_post(_row(author_kind="bot", bot_id=None, bot_name="Ada", bot_handle="ada",
                            bot_look=None, to_bots=[]))
    assert gone.author.bot_avatar is None


def test_a_post_carries_its_seen_cursor_place_and_its_number_in_the_chat():
    post = thread_post(_row())
    assert (post.seq, post.number) == (12, 7)


def test_a_post_may_call_no_bot_and_the_call_is_optional_to_send():
    from src.server.models.thread_post import ThreadPostIn

    assert ThreadPostIn(text="hello").bot_ids == []
    assert ThreadPostIn(text="hello", bot_ids=[BOT, REX]).bot_ids == [BOT, REX]


def test_a_post_calls_each_bot_once_in_the_order_named():
    from src.server.models.thread_post import ThreadPostIn

    assert ThreadPostIn(text="hi", bot_ids=[REX, BOT, REX]).bot_ids == [REX, BOT]


def test_bot_id_alone_is_one_call_for_pages_loaded_before_bot_ids():
    from src.server.models.thread_post import ThreadPostIn

    body = ThreadPostIn(text="hi", bot_id=BOT, join_bot=True)
    assert (body.bot_ids, body.bot_id, body.join_bot) == ([BOT], None, True)


def test_bot_id_and_bot_ids_together_are_refused():
    import pytest
    from pydantic import ValidationError

    from src.server.models.thread_post import ThreadPostIn

    with pytest.raises(ValidationError, match="not both"):
        ThreadPostIn(text="hi", bot_id=BOT, bot_ids=[REX])


def test_a_post_calls_at_most_five_bots():
    import pytest
    from pydantic import ValidationError

    from src.server.models.thread_post import CALLS_MAX, ThreadPostIn

    ids = [f"{n:08d}-3333-4333-8333-333333333333" for n in range(CALLS_MAX + 1)]
    assert len(ThreadPostIn(text="hi", bot_ids=ids[:CALLS_MAX]).bot_ids) == CALLS_MAX
    with pytest.raises(ValidationError, match="at most 5 bots"):
        ThreadPostIn(text="hi", bot_ids=ids)


def test_join_bot_goes_with_a_bot():
    import pytest
    from pydantic import ValidationError

    from src.server.models.thread_post import ThreadPostIn

    with pytest.raises(ValidationError, match="join_bot"):
        ThreadPostIn(text="hi", bot_ids=[], join_bot=True)


def _file(i: int, name: str) -> dict:
    return {"file_id": f"f-{i}", "name": name, "mime_type": "application/pdf", "size": 10}


def test_a_post_carries_its_files_in_order_and_a_post_of_none_an_empty_list():
    post = thread_post(_row(text="", files=[_file(0, "a.pdf"), _file(1, "b.pdf")]))
    assert [f.name for f in post.files] == ["a.pdf", "b.pdf"] and post.text == ""
    # A row read before files existed, or by a query that names none.
    assert thread_post(_row()).files == []


def test_a_whole_quote_names_the_quoted_files_and_a_selection_does_not():
    quote = {
        "quote_post_id": "p-0", "quote_author_kind": "member", "quote_user_id": "u-al",
        "quote_user_name": "Al", "quote_post_text": "", "quote_file_names": ["deck.pdf"],
    }
    whole = thread_post(_row(**quote, quote_text=None))
    part = thread_post(_row(**quote, quote_text="the"))
    assert whole.quote is not None and whole.quote.file_names == ["deck.pdf"]
    assert part.quote is not None and part.quote.file_names == []
