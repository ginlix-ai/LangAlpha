"""The recent conversation as plain text, for a Background model to predict
the next message from: what people wrote and the answers each turn ended on.
Tool calls, their results and the agent's reasoning stay out: they are most of
a long thread, and little of what the person says next.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from itertools import accumulate, takewhile

from langchain_core.messages import AIMessage, AnyMessage, HumanMessage

from src.server.services.history.projector import Written, opens_turn, people_wrote

_CUT = " [...] "
#: Who a message is marked as from: the person the suggestion is for, or
#: anyone else in a shared workspace.
USER, OTHER = "User", "Another member"
#: How many of a turn's messages are kept where they are too long together: the
#: one it opened on, and the newest.
_MOST_SAID = 8
#: A line in someone else's message that would read as the user's own, or as
#: an answer to them.
_NOT_THEIRS = re.compile(rf"^(?=[^\S\n]*(?:{USER}|Assistant)\s*[:：])", re.IGNORECASE | re.MULTILINE)


@dataclass
class Exchange:
    """What people wrote to a turn, each message marked with who it is from
    (nothing, for one the server posted), and the answer it ended on."""

    said: list[str] = field(default_factory=list)
    answer: str = ""
    #: Whether the answer was for the user, among others or alone.
    to_user: bool = True
    #: Whether it holds only words sent ahead of the message that opens it.
    ahead: bool = False


def member_names(messages: Sequence[AnyMessage]) -> dict[str, str]:
    """Each member who wrote in ``messages``, by id, with the name their
    latest message records. Empty in a personal workspace, whose messages
    record no writer."""
    wrote = (w.member for m in messages if isinstance(m, HumanMessage) for w in people_wrote(m))
    return {member.user_id: member.name for member in wrote if member}


def _users(said: Written, user_id: str) -> bool:
    return said.member is None or said.member.user_id == user_id


def _marked(said: Written, user_id: str) -> str:
    if _users(said, user_id):
        return f"{USER}: {said.text}"
    return f"{OTHER}: {_NOT_THEIRS.sub('> ', said.text)}"


def exchanges(messages: Sequence[AnyMessage], user_id: str) -> list[Exchange]:
    found: list[Exchange] = []
    for message in messages:
        last = found[-1] if found else None
        if isinstance(message, HumanMessage):
            wrote, opens = people_wrote(message), opens_turn(message)
            if not (wrote or opens):
                continue
            said = [_marked(w, user_id) for w in wrote if w.text]
            # A turn the server posted answers whom the one before it did.
            to_user = any(_users(w, user_id) for w in wrote) if wrote else last is None or last.to_user
            # Words sent mid-turn join the turn unless it had answered already,
            # and those sent ahead of a turn are answered with its message.
            if last and not last.answer and (last.ahead or not opens):
                last.said += said
                last.to_user |= to_user
                last.ahead &= not opens
            else:
                found.append(Exchange(said, to_user=to_user, ahead=not opens))
        elif isinstance(message, AIMessage) and last and not message.tool_calls:
            last.answer = message.text.strip() or last.answer
    return found


def _wide(c: str) -> bool:
    return ord(c) >= 0x2E80


def estimated_tokens(text: str) -> int:
    """About a token for four characters, or for one outside Latin scripts."""
    wide = sum(map(_wide, text))
    return wide + (len(text) - wide + 3) // 4


def _fitting(chars: Iterable[str], tokens: float) -> int:
    """How many of ``chars``, from the first, are within ``tokens``."""
    spent = accumulate(1 if _wide(c) else 0.25 for c in chars)
    return sum(1 for _ in takewhile(lambda so_far: so_far <= tokens, spent))


def clipped(text: str, tokens: int) -> str:
    """``text`` within ``tokens``, its middle cut: an answer opens on what it
    found and often closes on what could come next."""
    if estimated_tokens(text) <= tokens:
        return text
    side = (tokens - estimated_tokens(_CUT)) / 2
    head, tail = _fitting(text, side), _fitting(reversed(text), side)
    return text[:head].rstrip() + _CUT + text[len(text) - tail :].lstrip()


def _cut(marked: str, tokens: int) -> str:
    """A marked message with its words within ``tokens``, and who it is from whole."""
    who, words = marked.split(": ", 1)
    return f"{who}: {clipped(words, tokens)}"


def digest(messages: Sequence[AnyMessage], *, user_id: str, exchange_count: int, tokens: int) -> str:
    """The last ``exchange_count`` exchanges in about ``tokens``, or "" when
    the last turn left no answer to follow. The newest answer may take half;
    any other piece an eighth, the oldest dropped first. The first message
    anyone wrote leads when the exchanges leave it out, since it often says
    what the thread is for. ``user_id`` is who the suggestion is for."""
    all_of_them = exchanges(messages, user_id)
    if not all_of_them or not all_of_them[-1].answer:
        return ""
    # The turn it follows was the user's own, a report on their work included.
    all_of_them[-1].to_user = True
    small = tokens // 8
    first = next((e.said[0] for e in all_of_them if e.said), "")
    left, kept = tokens - small, []
    for index, exchange in enumerate(reversed(all_of_them[-exchange_count:])):
        said, share = exchange.said, small
        if estimated_tokens("\n\n".join(said)) > small:
            if len(said) > _MOST_SAID:
                said = said[:1] + said[1 - _MOST_SAID :]
            share = small // len(said)
        lines = [_cut(text, share) for text in said]
        if exchange.answer:
            speaker = "Assistant" if exchange.to_user else f"Assistant, to {OTHER.lower()}"
            lines.append(f"{speaker}: {clipped(exchange.answer, small if index else tokens // 2)}")
        block = "\n\n".join(lines)
        cost = estimated_tokens(block)
        if kept and cost > left:
            break
        kept.append((exchange, block))
        left -= cost
    kept.reverse()
    blocks = [block for _, block in kept if block]
    if first and not any(first in exchange.said for exchange, _ in kept):
        blocks.insert(0, f"The conversation began with:\n{_cut(first, small)}\n\nIts latest messages:")
    return "\n\n".join(blocks)
