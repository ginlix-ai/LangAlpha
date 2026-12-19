"""A post as the app reads it (``models/thread_post.py``): the bot a
member's post calls names its owner, since two people's bots may share a
name and a handle."""

from __future__ import annotations

from datetime import datetime, timezone

from src.server.models.thread_post import thread_post

BOT = "33333333-3333-4333-8333-333333333333"


def _row(**overrides) -> dict:
    row = {
        "post_id": "44444444-4444-4444-8444-444444444444", "post_seq": 12, "number": 7,
        "thread_id": "11111111-1111-4111-8111-111111111111",
        "author_kind": "member", "user_id": "u-bo", "user_name": "Bo Bennett",
        "bot_id": None, "bot_name": None, "bot_handle": None,
        "to_bot_id": BOT, "to_bot_name": "Ada", "to_bot_handle": "ada",
        "to_bot_owner_id": "u-bo", "to_bot_owner_name": "Bo Bennett",
        "text": "hi", "created_at": datetime.now(timezone.utc),
    }
    row.update(overrides)
    return row


def test_the_called_bot_names_its_owner():
    post = thread_post(_row()).model_dump(mode="json")
    assert post["to_bot"] == {
        "bot_id": BOT, "name": "Ada", "handle": "ada",
        "owner": {"user_id": "u-bo", "name": "Bo Bennett"},
        "avatar": None,
    }


def test_an_owner_with_no_name_is_named_by_id_alone():
    post = thread_post(_row(to_bot_owner_name=None))
    assert post.to_bot is not None and post.to_bot.owner is not None
    assert (post.to_bot.owner.user_id, post.to_bot.owner.name) == ("u-bo", None)


def test_a_deleted_bot_is_no_called_bot_at_all():
    post = thread_post(_row(to_bot_id=None, to_bot_name=None, to_bot_handle=None,
                            to_bot_owner_id=None, to_bot_owner_name=None))
    assert post.to_bot is None


def test_a_bots_own_post_calls_no_bot():
    post = thread_post(_row(author_kind="bot", bot_id=BOT, bot_name="Ada", bot_handle="ada",
                            to_bot_id=None, to_bot_name=None, to_bot_handle=None,
                            to_bot_owner_id=None, to_bot_owner_name=None))
    assert post.to_bot is None
    assert post.author.owner_name == "Bo Bennett"


PHOTO = {"kind": "photo", "url": "https://example.com/ada.png"}


def test_every_bot_a_post_names_carries_its_owners_look():
    """The bot that wrote it, the one it calls, a quoted bot and a comment's
    bot writer each carry the look as their owner set it, so every reader
    draws them alike."""
    post = thread_post(
        _row(author_kind="bot", bot_id=BOT, bot_name="Ada", bot_handle="ada", bot_look=PHOTO,
             to_bot_look=PHOTO, quote_post_id="q-1", quote_text=None, quote_post_text="hi",
             quote_author_kind="bot", quote_user_id="u-bo", quote_bot_id=BOT,
             quote_bot_name="Ada", quote_bot_handle="ada", quote_bot_look=PHOTO),
        {"count": 1, "last_at": datetime.now(timezone.utc), "last_post_id": "c-1", "last_seq": 13,
         "people": [{"author_kind": "bot", "user_id": "u-bo", "bot_id": BOT, "bot_name": "Ada",
                     "bot_handle": "ada", "bot_look": PHOTO}]},
    ).model_dump(mode="json")
    assert post["author"]["bot_avatar"] == PHOTO
    assert post["to_bot"]["avatar"] == PHOTO
    assert post["quote"]["author"]["bot_avatar"] == PHOTO
    assert post["comments"]["people"][0]["bot_avatar"] == PHOTO


def test_a_member_and_a_deleted_bot_carry_no_look():
    member = thread_post(_row(bot_look=PHOTO))
    assert member.author.bot_avatar is None
    gone = thread_post(_row(author_kind="bot", bot_id=None, bot_name="Ada", bot_handle="ada",
                            bot_look=None, to_bot_id=None))
    assert gone.author.bot_avatar is None


def test_a_post_carries_its_seen_cursor_place_and_its_number_in_the_chat():
    post = thread_post(_row())
    assert (post.seq, post.number) == (12, 7)


def test_a_post_may_call_no_bot_and_the_call_is_optional_to_send():
    from src.server.models.thread_post import ThreadPostIn

    assert ThreadPostIn(text="hello").bot_id is None
    assert ThreadPostIn(text="hello", bot_id=BOT).bot_id == BOT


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
