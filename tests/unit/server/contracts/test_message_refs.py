"""A message's id, ``<thread handle>#<number>``, as a bot writes and reads
it (``src/server/contracts/message_refs.py``)."""

from __future__ import annotations

import pytest

from src.server.contracts.message_refs import (
    NotQuotable,
    OwnChat,
    QuotedMessage,
    in_another_chat,
    message_ref,
    no_message_id,
    quoted_ref,
    split_ref,
)


def test_an_id_is_the_handle_then_the_number_after_a_hash():
    assert message_ref("tsmc-capex-4248", 12) == "tsmc-capex-4248#12"


def test_a_chat_with_no_handle_names_its_message_by_the_number_alone():
    assert message_ref(None, 3) == "#3"
    assert OwnChat("t-1").ref(3) == "#3"
    assert OwnChat("t-1", "ada-bots-1234", 4).ref(3) == "ada-bots-1234#3"


@pytest.mark.parametrize(
    "ref, split",
    [
        ("tsmc-capex-4248#12", ("tsmc-capex-4248", 12)),
        # The handle's own number is not the message's.
        ("tsmc-capex-4248", ("tsmc-capex-4248", None)),
        (" tsmc-capex-4248 # 12 ", ("tsmc-capex-4248", 12)),
        ("#12", ("", 12)),
        # The last hash splits, so a name with one of its own keeps it.
        ("a#b#12", ("a#b", 12)),
        # The form before ``#``: a chat name, not message 12.
        ("tsmc-4821/12", ("tsmc-4821/12", None)),
        ("tsmc-4821#x", ("tsmc-4821#x", None)),
        ("tsmc-4821#", ("tsmc-4821#", None)),
        ("tsmc-4821#-3", ("tsmc-4821#-3", None)),
        # Digits of another script are no number.
        ("tsmc-4821#١٢", ("tsmc-4821#١٢", None)),
    ],
)
def test_a_ref_splits_into_its_chat_and_number(ref, split):
    assert split_ref(ref) == split


@pytest.mark.parametrize(
    "quote, split",
    [
        # A bare number is a message of the chat the quote is sent to.
        ("12", ("", 12)),
        (" 12 ", ("", 12)),
        ("#12", ("", 12)),
        ("tsmc-capex-4248#12", ("tsmc-capex-4248", 12)),
        ("the margins one", ("the margins one", None)),
        ("12abc", ("12abc", None)),
    ],
)
def test_a_quote_takes_a_bare_number_as_this_chats(quote, split):
    assert quoted_ref(quote) == split


def test_a_quote_that_names_no_message_says_what_was_passed_and_an_example():
    said = no_message_id('the "margins"\n  one', "ada-bots-1234#12")
    assert isinstance(said, NotQuotable)
    assert str(said) == (
        "\"the 'margins' one\" is no message id, so nothing was sent. "
        "Pass one such as ada-bots-1234#12."
    )
    # What the bot passed is cut, so a long one is not read back whole.
    assert len(str(no_message_id("x" * 500, "#12"))) < 200


def test_another_chats_id_says_nothing_was_sent():
    said = in_another_chat("other-1234#5")
    assert isinstance(said, NotQuotable)
    assert str(said) == (
        "other-1234#5 is in another chat, so nothing was sent. "
        "quote takes a message of the chat you are sending to."
    )


def test_a_quoted_message_tells_the_app_where_to_find_the_original():
    """A steer is found by the key the app holds it by, any other user's
    message by the turn it opened, the bot's by its number."""
    steer = QuotedMessage(4, "user", "and Intel", turn_index=2, request_key="rk-4")
    assert steer.artifact() == {
        "number": 4, "author": "user", "text": "and Intel", "turn_index": 2,
        "request_key": "rk-4",
    }
    assert QuotedMessage(2, "bot", "Looking.").artifact() == {
        "number": 2, "author": "bot", "text": "Looking.", "turn_index": None,
        "request_key": None,
    }
