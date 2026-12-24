"""The short name a bot calls one message by: ``tsmc-capex-4248#12``.

A chat's thread handle, which never changes once it has its words, and the
message's number in that chat, after a ``#`` because a handle ends in a
number of its own. Group chats (``contracts/group_chat.py``) and a bot's own
chat (``services/bots/own_chat.py``) name their messages alike, so a bot
learns one form. People are never shown one.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, Optional


def message_ref(handle: Optional[str], number: int) -> str:
    """``<handle>#<number>``; the number alone for a chat with no handle."""
    return f"{handle or ''}#{number}"


def split_ref(ref: str) -> tuple[str, Optional[int]]:
    """A ref as its chat and the message's number: None for a whole chat
    named with no number, and no chat for a bare ``#12``."""
    head, mark, tail = ref.strip().rpartition("#")
    tail = tail.strip()
    if mark and tail.isascii() and tail.isdigit():
        return head.strip(), int(tail)
    return ref.strip(), None


def quoted_ref(quote: str) -> tuple[str, Optional[int]]:
    """:func:`split_ref` for a quote, where a bare ``12`` is a message of the
    chat the quote is sent to."""
    quote = quote.strip()
    return split_ref(f"#{quote}" if quote.isascii() and quote.isdigit() else quote)


class NotQuotable(Exception):
    """A quote that names no message of the chat it is sent to: the line the
    bot reads."""


def no_message_id(quote: str, example: str) -> NotQuotable:
    """A quote that names no message."""
    said = " ".join(quote.split())[:80].replace('"', "'")
    return NotQuotable(
        f'"{said}" is no message id, so nothing was sent. Pass one such as {example}.'
    )


def in_another_chat(ref: str) -> NotQuotable:
    return NotQuotable(
        f"{ref} is in another chat, so nothing was sent. "
        "quote takes a message of the chat you are sending to."
    )


@dataclass(frozen=True)
class OwnChat:
    """A bot's own chat, on a turn of it."""

    thread_id: str
    #: The chat's thread handle; None for a thread left without one.
    handle: Optional[str] = None
    #: None for a build between turns, which sends nothing.
    turn_index: Optional[int] = None

    def ref(self, number: int) -> str:
        return message_ref(self.handle, number)


@dataclass(frozen=True)
class QuotedMessage:
    """A message of a bot's own chat as a quote of it shows it, and where the
    app finds the original: a bot's by its ``number``, a message sent while a
    turn ran by its ``request_key``, any other as what opened ``turn_index``."""

    number: int
    author: Literal["user", "bot"]
    text: str
    turn_index: Optional[int] = None
    request_key: Optional[str] = None

    def artifact(self) -> dict[str, Any]:
        return {
            "number": self.number,
            "author": self.author,
            "text": self.text,
            "turn_index": self.turn_index,
            "request_key": self.request_key,
        }
