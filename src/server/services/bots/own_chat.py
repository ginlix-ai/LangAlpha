"""The numbers of a bot's own chat: which message a ref names there.

A bot that answers in messages calls each message of its chat by a ref
(``contracts/message_refs.py``): its user's as the bot reads it, in the line
about the turn or the line a steer arrives in, and its own in the result of
the ``send_message`` that posted it. What a turn the server opened says (a
report, a wake) is nobody's message and has none.

A number is a convenience: one that cannot be given leaves the message as it
was, read or sent without one. Only a quote the bot asked for can refuse a
send.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Sequence
from typing import Optional

from src.server.contracts.message_refs import NotQuotable, OwnChat, QuotedMessage
from src.server.database import bot_chat_messages as chat_db
from src.server.database.bot_chat_messages import Kind, Message
from src.server.services.thread_handles import quoted_number
from src.server.utils.thread_stamp import typed_words

logger = logging.getLogger(__name__)


def user_message(
    source_key: str,
    kind: Kind,
    text: str,
    *,
    shown: Optional[dict] = None,
    request_key: Optional[str] = None,
) -> Message:
    """A message of the user's, to number. ``shown`` is what a reader is
    shown of a send with file comments (``ShownSend``), whose ``text`` also
    holds what the agent reads of them. ``request_key`` is the key the app
    holds a message sent in a turn by."""
    if shown:
        comments = shown.get("comments") or []
        words = shown.get("note") or (comments[0].get("text") if comments else "") or ""
    else:
        words = typed_words(text)
    return Message(source_key=source_key, kind=kind, text=words, request_key=request_key)


async def number_read(chat: OwnChat, messages: Sequence[Message]) -> list[Optional[str]]:
    """The ref of each message the chat's turn reads, in reading order; None
    for all of them when no number can be given."""
    try:
        numbers = await chat_db.number_messages(chat.thread_id, messages, chat.turn_index)
    except Exception:
        logger.warning("[OWN_CHAT] no numbers for what the turn reads", exc_info=True)
        return [None] * len(messages)
    return [chat.ref(n) for n in numbers]


async def opener_ref(chat: OwnChat) -> Optional[str]:
    """The ref of the message the chat's turn opened on, for a turn run over
    on it (a retry, a regenerate), whose request carries no message."""
    if chat.turn_index is None:
        return None
    try:
        number = await chat_db.opener_number(chat.thread_id, chat.turn_index)
    except Exception:
        logger.warning("[OWN_CHAT] no number for the turn's message", exc_info=True)
        return None
    return chat.ref(number) if number else None


async def post(
    chat: OwnChat, key: Optional[str], text: str, quote: Optional[str] = None
) -> tuple[Optional[int], Optional[QuotedMessage]]:
    """Number a message the bot posted in its chat by the call ``key`` names
    (a call with no key is a message of its own each time it runs), and read
    the message it quotes. No number when none could be given, and
    no quote for the message right above the post. Raises
    :class:`NotQuotable` for a quote that names no message of the chat, and
    whatever the read did when the quote could not be read."""
    message = Message(source_key=f"call:{key or uuid.uuid4()}", kind="post", text=text)
    if not quote:
        try:
            return await chat_db.post(chat.thread_id, message, chat.turn_index)
        except Exception:
            logger.warning("[OWN_CHAT] no number for a posted message", exc_info=True)
            return None, None
    number = await quoted_number(quote, chat.handle, chat.thread_id)
    posted, quoted = await chat_db.post(chat.thread_id, message, chat.turn_index, number)
    if posted is None:
        raise NotQuotable(
            f"This conversation has no message {chat.ref(number)}, so nothing was sent."
        )
    return posted, quoted
