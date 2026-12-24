"""A governed call's reply on its way back to the caller.

A vendor that confirms its own orders answers the first frame of an order
with a question (``input_required``) and runs nothing until the same call
comes again with the answer. The relay let that first frame out once, so the
family hands the dispatch back before the question reaches the caller: the
caller sends its continuation the moment it reads the question, and that
frame has to find the dispatch free.

On a session-era vendor the question is a request on the call's own stream
instead, answered in a frame of its own before the vendor answers the call,
so everything but the answer is passed on as it comes.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncGenerator, AsyncIterator
from typing import TYPE_CHECKING, Any

import anyio

from src.server.services.egress.jsonrpc import answers, asks_for_input

from src.server.services.connector_families import ReopenableFrame

if TYPE_CHECKING:
    from src.server.services.connector_families import GovernedFrame

logger = logging.getLogger(__name__)

# SSE ends a line at CRLF, a lone CR or a lone LF, and an event at the empty
# line after its last field.
_LINE_END = re.compile(rb"\r\n|\r|\n")


async def governed_reply(
    body: AsyncGenerator[bytes, None],
    governed: GovernedFrame,
    content_type: str | None,
    request_id: Any,
    deadline: float,
) -> AsyncIterator[bytes]:
    """``body`` with its answer held until the family has read it.

    A JSON reply is all answer. An event stream goes on event by event, the
    answer's own once whole and read, and everything after it as it comes:
    a vendor may keep the stream open after it answers. A reply cut short
    holds no whole answer to ask with, so it hands nothing back. ``deadline``
    is the relay's, on the loop's clock, and bounds the hand-back too.
    """
    sse = (content_type or "").partition(";")[0].strip().lower() == "text/event-stream"
    events = _Events()
    held = bytearray()
    answered = False
    try:
        async for piece in body:
            if answered:
                yield piece
                continue
            if not sse:
                held += piece
                continue
            for event in events.feed(piece):
                if not answered and answers(event):
                    answered = True
                    await _hand_back_if_asked(event, governed, request_id, deadline)
                yield event
            if answered and (rest := events.take_rest()):
                yield rest
        tail = bytes(held) if not sse else events.take_rest()
        if not answered and tail:
            if answers(tail):
                await _hand_back_if_asked(tail, governed, request_id, deadline)
            yield tail
    finally:
        with anyio.CancelScope(shield=True):
            await body.aclose()


async def _hand_back_if_asked(
    answer: bytes, governed: GovernedFrame, request_id: Any, deadline: float
) -> None:
    if not asks_for_input(answer, request_id):
        return
    if not isinstance(governed, ReopenableFrame):
        logger.info(
            "[egress_relay] a governed frame was answered with a question; its "
            "family hands nothing back, so the continuation is refused"
        )
        return
    try:
        async with asyncio.timeout_at(deadline):
            await governed.reopen()
    except Exception:
        # The question still goes on: the continuation it prompts then
        # finds the dispatch taken and is refused, so the order fails
        # closed rather than the caller reading a reply cut short.
        logger.warning(
            "[egress_relay] could not hand back a dispatch after a question",
            exc_info=True,
        )


class _Events:
    """SSE events cut from a stream as their ends arrive.

    Each byte is searched once however the stream is chunked, so one large
    event costs its length rather than its length times its chunks. A CR
    ends its line at once, as an SSE reader takes it, and an LF arriving
    next is the rest of that CRLF rather than another line end, so a
    question ending in a lone CR is not held for bytes that never come.
    """

    def __init__(self) -> None:
        self._buffer = bytearray()
        self._line = 0  # where the line being read starts
        self._scan = 0  # where the next search for a line end starts
        self._after_cr = False

    def feed(self, piece: bytes) -> list[bytes]:
        self._buffer += piece
        if self._after_cr and self._buffer[self._scan : self._scan + 1] == b"\n":
            self._scan = self._line = self._scan + 1
        self._after_cr = False
        events = []
        while (end := _LINE_END.search(self._buffer, self._scan)) is not None:
            self._after_cr = end.group() == b"\r" and end.end() == len(self._buffer)
            empty = end.start() == self._line
            self._scan = self._line = end.end()
            if empty:
                events.append(bytes(self._buffer[: end.end()]))
                del self._buffer[: end.end()]
                self._scan = self._line = 0
        self._scan = len(self._buffer)
        return events

    def take_rest(self) -> bytes:
        """What is held of an event not yet ended, handed over whole."""
        rest = bytes(self._buffer)
        self._buffer.clear()
        self._scan = self._line = 0
        return rest
