"""The recent conversation as plain text, for a Background model to predict
the next message from: what the person wrote and the answers each turn ended
on. Tool calls, their results and the agent's reasoning stay out: they are
most of a long thread, and little of what the person says next.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from itertools import accumulate, takewhile

from langchain_core.messages import AIMessage, AnyMessage, HumanMessage

from src.server.services.history.projector import STEERING_MARKERS, human_kind

_CUT = " [...] "
#: The opening of a message the server posted (a report-back, a wake).
_NOTICE_OPEN = "<system>"


@dataclass
class Exchange:
    """What the person wrote to a turn (nothing, for one the server posted)
    and the answer it ended on."""

    said: list[str] = field(default_factory=list)
    answer: str = ""


def exchanges(messages: Sequence[AnyMessage]) -> list[Exchange]:
    found: list[Exchange] = []
    for message in messages:
        if isinstance(message, HumanMessage):
            kind, text = human_kind(message), message.text.strip()
            if kind == "plain":
                notice = text.startswith(_NOTICE_OPEN)
                found.append(Exchange([] if notice or not text else [text]))
            elif kind == "steering" and found and text.startswith(STEERING_MARKERS[0].strip()):
                found[-1].said.append(text.removeprefix(STEERING_MARKERS[0].strip()).strip())
        elif isinstance(message, AIMessage) and found and not message.tool_calls:
            found[-1].answer = message.text.strip() or found[-1].answer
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


def digest(messages: Sequence[AnyMessage], *, exchange_count: int, tokens: int) -> str:
    """The last ``exchange_count`` exchanges in about ``tokens``, or "" when
    the last turn left no answer to follow. The newest answer may take half;
    any other piece an eighth, the oldest dropped first. The person's first
    message leads when the exchanges leave it out, since it often says what
    the thread is for."""
    all_of_them = exchanges(messages)
    if not all_of_them or not all_of_them[-1].answer:
        return ""
    small = tokens // 8
    first = next((e.said[0] for e in all_of_them if e.said), "")
    left, kept = tokens - small, []
    for index, exchange in enumerate(reversed(all_of_them[-exchange_count:])):
        said = "\n\n".join(f"User: {text}" for text in exchange.said)
        lines = [clipped(said, small)] if said else []
        if exchange.answer:
            lines.append(f"Assistant: {clipped(exchange.answer, small if index else tokens // 2)}")
        block = "\n\n".join(lines)
        cost = estimated_tokens(block)
        if kept and cost > left:
            break
        kept.append((exchange, block))
        left -= cost
    kept.reverse()
    blocks = [block for _, block in kept if block]
    if first and not any(first in exchange.said for exchange, _ in kept):
        blocks.insert(0, f"The conversation began with:\nUser: {clipped(first, small)}\n\nIts latest messages:")
    return "\n\n".join(blocks)
