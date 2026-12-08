"""How a governed reply's event stream is cut into events.

The relay holds a governed call's answer until it is whole, so it has to see
each event end as it arrives, under every line ending SSE allows and however
the vendor chunks the stream, without reading the same bytes again per chunk.
"""

from __future__ import annotations

import time

import pytest

from src.server.services.egress.governed_reply import _Events

STREAM = (
    b"event: message\r\ndata: {\"a\":1}\r\n\r\n"
    b"data: {\"b\":2}\r\r"
    b": comment\n\n"
    b"data: {\"c\":3}\n"
)
EVENTS = [
    b"event: message\r\ndata: {\"a\":1}\r\n\r\n",
    b"data: {\"b\":2}\r\r",
    b": comment\n\n",
]


@pytest.mark.parametrize("size", [1, 2, 3, 5, 7, 16, len(STREAM)])
def test_the_events_are_the_same_however_the_stream_is_chunked(size):
    events = _Events()
    seen = []
    for at in range(0, len(STREAM), size):
        seen += events.feed(STREAM[at : at + size])

    rest = events.take_rest()
    # A CRLF split across pieces ends its line at the CR, so its LF may ride
    # at the head of the next event: the bytes are the stream's, in order.
    assert b"".join(seen) + rest == STREAM
    assert [e.lstrip(b"\n").rstrip(b"\r\n") for e in seen] == [
        e.rstrip(b"\r\n") for e in EVENTS
    ]
    assert rest.lstrip(b"\n") == b"data: {\"c\":3}\n"


def test_a_crlf_split_across_pieces_is_one_line_end():
    events = _Events()

    assert events.feed(b"data: x\r") == []
    assert events.feed(b"\n") == []
    assert events.feed(b"\r\n") == [b"data: x\r\n\r\n"]


def test_an_event_ended_by_a_lone_cr_is_cut_at_once():
    """The vendor may send nothing more until it is answered."""
    events = _Events()

    assert events.feed(b"data: x\r\r") == [b"data: x\r\r"]
    # An LF next is the rest of that CRLF, not an empty line of its own.
    assert events.feed(b"\ndata: y\n\n") == [b"\ndata: y\n\n"]


def test_a_large_event_in_small_pieces_is_read_once():
    """Quadratic in the event's chunks, 2 MiB in 1 KiB pieces took tens of
    seconds; read once it takes well under one."""
    event = b"data: " + b"x" * (2 * 1024 * 1024) + b"\n\n"
    events = _Events()
    started = time.perf_counter()
    seen = []
    for at in range(0, len(event), 1024):
        seen += events.feed(event[at : at + 1024])

    assert seen == [event]
    assert time.perf_counter() - started < 2
