"""Ids in a bot's own chat (``services/bots/own_chat.py``), the quote a send
names (``thread_handles.quoted_number``) and the ``send_message`` that posts
and quotes there (``post_here``).

The table is a fake here that numbers as ``database/bot_chat_messages.py``
does (one live row per ``source_key``, from the chat's highest), which
``tests/integration/test_bot_chat_messages_db.py`` proves against Postgres,
with an edit's and a regenerate's rewind.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Optional
from unittest.mock import AsyncMock, patch

import pytest

from src.server.contracts.conversation_messages import CONVERSATION_MESSAGE
from src.server.contracts.message_refs import NotQuotable, OwnChat, QuotedMessage
from src.server.database import bot_chat_messages as chat_db
from src.server.database.bot_chat_messages import Message
from src.server.services.bots import own_chat
from src.server.services.thread_handles import quoted_number
from src.tools.messaging.conversation import post_here

THREAD = "11111111-1111-4111-8111-111111111111"
CHAT = OwnChat(THREAD, "ada-bots-1234", 3)
HELD_BY = "src.server.database.thread_handles.held_by"


class FakeChat:
    """``bot_chat_messages`` for one test: rows by thread, in number order."""

    def __init__(self) -> None:
        self.rows: dict[str, list[dict[str, Any]]] = {}
        self.fail = False

    def _live(self, thread_id: str, key: str) -> Optional[dict[str, Any]]:
        rows = self.rows.get(thread_id, [])
        return next((r for r in rows if r["source_key"] == key and not r["gone"]), None)

    def _number(self, thread_id: str, message: Message, turn_index) -> int:
        row = self._live(thread_id, message.source_key)
        if row is not None:
            row.update(kind=message.kind, turn_index=turn_index, request_key=message.request_key)
            return row["number"]
        rows = self.rows.setdefault(thread_id, [])
        number = max((r["number"] for r in rows), default=0) + 1
        rows.append({
            "number": number, "kind": message.kind, "source_key": message.source_key,
            "text": message.text, "turn_index": turn_index,
            "request_key": message.request_key, "gone": False,
        })
        return number

    async def number_messages(self, thread_id, messages, turn_index) -> list[int]:
        if self.fail:
            raise RuntimeError("database down")
        return [self._number(thread_id, m, turn_index) for m in messages]

    async def opener_number(self, thread_id, turn_index) -> Optional[int]:
        if self.fail:
            raise RuntimeError("database down")
        numbers = [
            r["number"] for r in self.rows.get(thread_id, [])
            if r["turn_index"] == turn_index and r["kind"] == "opener" and not r["gone"]
        ]
        return max(numbers, default=None)

    async def post(self, thread_id, message, turn_index, quote=None):
        if self.fail:
            raise RuntimeError("database down")
        own = self._live(thread_id, message.source_key)
        below = own["number"] if own else None
        live = [
            r for r in self.rows.get(thread_id, [])
            if not r["gone"] and (below is None or r["number"] < below)
        ]
        quoted = None
        if quote is not None:
            quoted = next((r for r in live if r["number"] == quote), None)
            if quoted is None:
                return None, None
        number = self._number(thread_id, message, turn_index)
        if quoted is None or not any(r["number"] > quote for r in live):
            return number, None
        sent_in_turn = quoted["kind"] in ("ahead", "steer")
        return number, QuotedMessage(
            number=quoted["number"],
            author="bot" if quoted["kind"] == "post" else "user",
            text=quoted["text"],
            turn_index=(
                None if sent_in_turn and not quoted["request_key"] else quoted["turn_index"]
            ),
            request_key=quoted["request_key"] if sent_in_turn else None,
        )


@pytest.fixture
def db():
    fake = FakeChat()
    with (
        patch.object(chat_db, "number_messages", side_effect=fake.number_messages),
        patch.object(chat_db, "opener_number", side_effect=fake.opener_number),
        patch.object(chat_db, "post", side_effect=fake.post),
    ):
        yield fake


async def _open(text: str = "how did TSMC guide?", key: str = "rk-0", chat: OwnChat = CHAT):
    """The turn's opener, numbered as a fresh turn numbers it."""
    message = own_chat.user_message(f"send:{key}", "opener", text)
    return (await own_chat.number_read(chat, [message]))[0]


def _steer(job_id: str, text: str, request_key: Optional[str] = None, kind="steer") -> Message:
    return own_chat.user_message(
        chat_db.steer_key(job_id), kind, text, request_key=request_key
    )


# -- a message of the user's ---------------------------------------------------------


def test_a_users_message_keeps_the_key_kind_and_request_key_it_is_given():
    assert own_chat.user_message("steer:j-1", "steer", "and Intel", request_key="rk-1") == (
        Message("steer:j-1", "steer", "and Intel", "rk-1")
    )
    assert own_chat.user_message("send:rk-1", "opener", "and Intel") == (
        Message("send:rk-1", "opener", "and Intel", None)
    )
    assert chat_db.steer_key("j-1") == "steer:j-1"


def test_a_users_message_keeps_their_own_words_for_a_quote():
    text = '<quote source="a.md">the old line</quote>\n<reply>why this?</reply>'
    assert own_chat.user_message("send:rk-1", "opener", text).text == "why this?"


@pytest.mark.parametrize(
    "shown, words",
    [
        ({"note": "why this?", "comments": [{"text": "a margin"}]}, "why this?"),
        ({"note": "", "comments": [{"text": "a margin"}, {"text": "and this"}]}, "a margin"),
        ({"note": "", "comments": []}, ""),
    ],
)
def test_a_send_with_file_comments_is_quoted_by_its_note_else_its_first_comment(shown, words):
    text = '<file-comments>\n<comment file="a.md">a margin</comment>\n</file-comments>'
    message = own_chat.user_message("steer:j-1", "steer", text, shown=shown)
    assert message.text == words
    assert "<file-comments" not in message.text


# -- numbering what a turn reads ---------------------------------------------------


@pytest.mark.asyncio
async def test_what_a_turn_reads_is_numbered_in_reading_order(db):
    messages = [
        _steer("j-1", "also check Samsung", kind="ahead"),
        own_chat.user_message("send:rk-2", "opener", "how did TSMC guide?"),
    ]
    assert await own_chat.number_read(CHAT, messages) == ["ada-bots-1234#1", "ada-bots-1234#2"]
    assert [(r["kind"], r["turn_index"]) for r in db.rows[THREAD]] == [
        ("ahead", 3), ("opener", 3),
    ]


@pytest.mark.asyncio
async def test_a_message_read_again_keeps_its_number(db):
    """A retry of the turn, or a steer read in a later turn, meets the number
    it had; the same words sent again are another message."""
    assert await _open("thanks", key="rk-1") == "ada-bots-1234#1"
    assert await _open("thanks", key="rk-1") == "ada-bots-1234#1"
    assert await _open("thanks", key="rk-2", chat=OwnChat(THREAD, "ada-bots-1234", 5)) == (
        "ada-bots-1234#2"
    )


@pytest.mark.asyncio
async def test_a_chat_with_no_handle_names_its_messages_by_number(db):
    assert await _open(chat=OwnChat(THREAD, None, 3)) == "#1"


@pytest.mark.asyncio
async def test_a_numbering_failure_leaves_every_message_without_one(db):
    db.fail = True
    messages = [_steer("j-1", "a"), _steer("j-2", "b")]
    assert await own_chat.number_read(CHAT, messages) == [None, None]


# -- the message a turn run over opened on -------------------------------------------


@pytest.mark.asyncio
async def test_a_turn_run_over_finds_the_number_its_opener_had(db):
    await _open()
    await own_chat.number_read(CHAT, [_steer("j-1", "and Intel", "rk-1")])
    assert await own_chat.opener_ref(CHAT) == "ada-bots-1234#1"


@pytest.mark.asyncio
async def test_a_turn_run_over_with_no_number_yet_has_none(db):
    assert await own_chat.opener_ref(CHAT) is None


@pytest.mark.asyncio
async def test_a_build_between_turns_reads_no_opener(db):
    read = AsyncMock()
    with patch.object(chat_db, "opener_number", read):
        assert await own_chat.opener_ref(OwnChat(THREAD, "ada-bots-1234")) is None
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_opener_that_cannot_be_read_has_no_id(db):
    db.fail = True
    assert await own_chat.opener_ref(CHAT) is None


# -- a message the bot posts -----------------------------------------------------


@pytest.mark.asyncio
async def test_a_posted_message_gets_its_number_once_per_call(db):
    assert await own_chat.post(CHAT, "k-1", "Done.") == (1, None)
    assert await own_chat.post(CHAT, "k-1", "Done.") == (1, None)
    (row,) = db.rows[THREAD]
    assert (row["kind"], row["source_key"], row["turn_index"]) == ("post", "call:k-1", 3)


@pytest.mark.asyncio
async def test_a_call_with_no_key_is_a_message_of_its_own_each_time(db):
    assert await own_chat.post(CHAT, None, "Done.") == (1, None)
    assert await own_chat.post(CHAT, None, "Done.") == (2, None)


@pytest.mark.asyncio
async def test_a_failed_number_without_a_quote_is_no_failure(db):
    db.fail = True
    assert await own_chat.post(CHAT, "k-1", "Done.") == (None, None)


@pytest.mark.asyncio
async def test_a_quote_the_chat_lacks_is_not_quotable_and_writes_nothing(db):
    await _open()
    with pytest.raises(NotQuotable, match=r"^This conversation has no message ada-bots-1234#9,"):
        await own_chat.post(CHAT, "k-1", "Up 8%.", "9")
    assert len(db.rows[THREAD]) == 1


@pytest.mark.asyncio
async def test_a_quote_that_cannot_be_read_raises_the_read_failure(db):
    await _open()
    db.fail = True
    with pytest.raises(RuntimeError):
        await own_chat.post(CHAT, "k-1", "Up 8%.", "#1")


# -- which number a quote names ----------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "quote", ["12", " 12 ", "#12", "ada-bots-1234#12", "ADA-BOTS-1234#12", f"{THREAD}#12",
              f"{THREAD.upper()}#12"],
)
async def test_a_quote_names_a_message_of_this_chat(quote):
    held = AsyncMock(return_value=False)
    with patch(HELD_BY, held):
        assert await quoted_number(quote, "ada-bots-1234", THREAD) == 12
    held.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_quote_may_name_the_chat_by_a_handle_it_had():
    held = AsyncMock(return_value=True)
    with patch(HELD_BY, held):
        assert await quoted_number("Old-Name-9#12", "ada-bots-1234", THREAD) == 12
    held.assert_awaited_once_with("old-name-9", THREAD)


@pytest.mark.asyncio
async def test_a_quote_of_another_chat_is_refused():
    with patch(HELD_BY, AsyncMock(return_value=False)):
        with pytest.raises(NotQuotable) as e:
            await quoted_number("other-chat-5678#1", "ada-bots-1234", THREAD)
    assert str(e.value) == (
        "other-chat-5678#1 is in another chat, so nothing was sent. "
        "quote takes a message of the chat you are sending to."
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("quote", ["the first one", "ada-bots-1234", "#x", "", "12abc"])
async def test_a_quote_that_names_no_message_is_refused_with_an_example(quote):
    with pytest.raises(NotQuotable) as e:
        await quoted_number(quote, "ada-bots-1234", THREAD)
    assert "is no message id, so nothing was sent. Pass one such as ada-bots-1234#12." in str(
        e.value
    )


@pytest.mark.asyncio
async def test_a_chat_with_no_handle_takes_a_bare_number_or_its_id():
    assert await quoted_number("#4", None, THREAD) == 4
    assert await quoted_number(f"{THREAD}#4", None, THREAD) == 4


# -- posting and quoting with post_here -----------------------------------------------


@pytest.mark.asyncio
async def test_a_numbering_failure_never_fails_a_send(db):
    db.fail = True
    text, artifact = await post_here(CHAT, "Done.", key="k-1")
    assert text == "status: sent\nto: this conversation"
    assert artifact == {"type": CONVERSATION_MESSAGE}


@pytest.mark.asyncio
async def test_a_posted_message_says_its_id(db):
    await _open()
    text, artifact = await post_here(CHAT, "Up 8%.", key="k-1")
    assert text == "status: sent\nto: this conversation, as ada-bots-1234#2"
    assert artifact == {"type": CONVERSATION_MESSAGE, "number": 2}


@pytest.mark.asyncio
@pytest.mark.parametrize("quote", ["1", "#1", "ada-bots-1234#1", f"{THREAD}#1"])
async def test_a_quote_of_an_older_message_is_drawn_above_the_post(db, quote):
    await _open()
    await own_chat.post(CHAT, "k-0", "Looking.")
    text, artifact = await post_here(CHAT, "Up 8%.", key="k-1", quote=quote)
    assert text == "status: sent\nto: this conversation, as ada-bots-1234#3"
    assert artifact["quote"] == {
        "number": 1, "author": "user", "text": "how did TSMC guide?", "turn_index": 3,
        "request_key": None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["ahead", "steer"])
async def test_a_quoted_steer_says_the_key_the_app_holds_it_by(db, kind):
    await _open()
    await own_chat.number_read(CHAT, [_steer("j-1", "and Intel", "rk-1", kind)])
    await own_chat.post(CHAT, "k-0", "Looking.")
    _, artifact = await post_here(CHAT, "Intel too.", key="k-1", quote="#2")
    assert artifact["quote"] == {
        "number": 2, "author": "user", "text": "and Intel", "turn_index": 3,
        "request_key": "rk-1",
    }


@pytest.mark.asyncio
async def test_quoting_the_newest_message_shows_no_quote(db):
    await _open()
    text, artifact = await post_here(CHAT, "Up 8%.", key="k-1", quote="#1")
    assert text == "status: sent\nto: this conversation, as ada-bots-1234#2"
    assert "quote" not in artifact


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "quote, line",
    [
        ("other-chat-5678#1", "other-chat-5678#1 is in another chat, so nothing was sent."),
        ("ada-bots-1234#9", "This conversation has no message ada-bots-1234#9, so nothing was sent."),
        ("9", "This conversation has no message ada-bots-1234#9, so nothing was sent."),
        ("#0", "This conversation has no message ada-bots-1234#0, so nothing was sent."),
        ("the first one", '"the first one" is no message id, so nothing was sent. '
         "Pass one such as ada-bots-1234#12."),
    ],
)
async def test_a_quote_of_another_chat_or_an_unknown_number_sends_nothing(db, quote, line):
    await _open()
    with patch(HELD_BY, AsyncMock(return_value=False)):
        text, artifact = await post_here(CHAT, "Up 8%.", key="k-1", quote=quote)
    assert text.startswith("status: failed\ncode: invalid_request\n")
    assert line in text
    assert artifact is None
    # Nothing was posted, so nothing was numbered.
    assert len(db.rows[THREAD]) == 1


@pytest.mark.asyncio
async def test_a_quote_that_cannot_be_read_sends_nothing(db):
    await _open()
    db.fail = True
    text, artifact = await post_here(CHAT, "Up 8%.", key="k-1", quote="#1")
    assert text.startswith("status: failed\ncode: unavailable\n")
    assert artifact is None


@pytest.mark.asyncio
async def test_a_refused_message_is_neither_quoted_nor_numbered(db):
    text, artifact = await post_here(CHAT, "", key="k-1", quote="#1")
    assert text.startswith("status: failed")
    assert artifact is None
    assert db.rows == {}


# -- the tool, end to end ------------------------------------------------------------


@pytest.mark.asyncio
async def test_send_message_numbers_its_post_by_the_call_and_takes_a_number_as_a_quote(
    db, monkeypatch
):
    """A model may pass the quote as a number; the post is keyed by the call
    joined to the message that made it, so a retried call keeps its id and
    its quote."""
    from langchain_core.messages import AIMessage

    from src.config import env
    from src.tools.agent_messages.tool import message_id_for
    from src.tools.messaging import build_conversation_tools

    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", "")
    (send,), _ = build_conversation_tools("analyst", CHAT, apps=False)
    await _open()
    await own_chat.post(CHAT, "k-0", "Looking.")
    made = AIMessage("", id="m-7", tool_calls=[{"name": "send_message", "args": {}, "id": "call-1"}])
    call = {
        "type": "tool_call", "name": "send_message", "id": "call-1",
        "args": {"text": "Up 8%.", "quote": 1, "state": {"messages": [made]}},
    }
    config = {"configurable": {"run_id": "r-1"}}
    result = await send.ainvoke(call, config=config)
    assert result.content == "status: sent\nto: this conversation, as ada-bots-1234#3"
    assert result.artifact["quote"]["number"] == 1
    assert db.rows[THREAD][2]["source_key"] == f"call:{message_id_for('m-7', 'r-1', 'call-1')}"
    again = await send.ainvoke(call, config=config)
    assert (again.content, again.artifact) == (result.content, result.artifact)
    assert len(db.rows[THREAD]) == 3


# -- the chat a turn is in ------------------------------------------------------------


def test_own_chat_is_only_a_bots_that_answers_in_messages():
    from src.server.services.bots.profile import BotTurn
    from src.server.services.thread_agent import AgentInputs

    def inputs(bot):
        return SimpleNamespace(thread_id=THREAD, chat_handle="ada-bots-1234", bot=bot)

    def bot(reply_style):
        return BotTurn(
            name="Ada", handle="ada", description="", keeps_description=False,
            work_style="auto", reply_style=reply_style, hands_to=None,
        )

    assert AgentInputs.own_chat(inputs(bot("messages")), 4) == OwnChat(THREAD, "ada-bots-1234", 4)
    assert AgentInputs.own_chat(inputs(bot("one_answer")), 4) is None
    assert AgentInputs.own_chat(inputs(None), 4) is None


@pytest.mark.asyncio
async def test_a_chat_handle_that_cannot_be_read_leaves_the_ids_bare():
    """An id is never why a turn fails."""
    from src.server.services.thread_agent import _chat_handle

    read = "src.server.database.thread_handles.current_handles"
    with patch(read, AsyncMock(side_effect=RuntimeError("db down"))):
        assert await _chat_handle(THREAD) is None
    with patch(read, AsyncMock(return_value={THREAD: "ada-bots-1234"})):
        assert await _chat_handle(THREAD) == "ada-bots-1234"
    with patch(read, AsyncMock()) as never:
        assert await _chat_handle(None) is None
    never.assert_not_awaited()
