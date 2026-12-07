"""WebSocket framing, both ends of it: the runtime dials Chrome's DevTools as a
client (``devtools``, ``cdp``) and serves the video to viewers (``video``).
The runtime ships with the standard library only, so the framing is its own."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import struct

ACCEPT_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
CONTINUATION, TEXT, BINARY, CLOSE, PING, PONG = 0x0, 0x1, 0x2, 0x8, 0x9, 0xA
_OPCODES = frozenset({CONTINUATION, TEXT, BINARY, CLOSE, PING, PONG})
# Frames one message may come in: empty ones add nothing to its size, so a
# peer could otherwise grow it without end.
_MAX_FRAGMENTS = 1024


class Closed(Exception):
    """The other end closed the connection, or broke the protocol."""


def accept_key(key: bytes) -> bytes:
    """The ``Sec-WebSocket-Accept`` answering a handshake's *key*."""
    return base64.b64encode(hashlib.sha1(key.strip() + ACCEPT_GUID).digest())


def frame(opcode: int, payload: bytes, *, mask: bool) -> bytes:
    """One whole frame. A client's frames are masked, a server's are not."""
    size = len(payload)
    flag = 0x80 if mask else 0
    if size < 126:
        head = struct.pack("!BB", 0x80 | opcode, flag | size)
    elif size < 1 << 16:
        head = struct.pack("!BBH", 0x80 | opcode, flag | 126, size)
    else:
        head = struct.pack("!BBQ", 0x80 | opcode, flag | 127, size)
    if not mask:
        return head + payload
    key = os.urandom(4)
    return head + key + masked(payload, key)


def masked(payload: bytes, mask: bytes) -> bytes:
    if not payload:
        return payload
    repeated = (mask * (len(payload) // 4 + 1))[: len(payload)]
    return (int.from_bytes(payload, "big") ^ int.from_bytes(repeated, "big")).to_bytes(len(payload), "big")


async def read_message(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, limit: int, mask: bool
) -> tuple[int, bytes]:
    """The next whole data message and its opcode, answering pings on the way.
    *mask* is how this end masks what it sends; a message larger than *limit*
    breaks the connection, as one a peer could make arbitrarily large would.
    A frame a parser could read two ways breaks it too (RFC 6455, 5.2 to 5.5):
    a peer's frames are masked exactly when this end's are not, a control frame
    is whole and short, and no message starts inside another."""
    opcode, parts, size = None, [], 0
    while True:
        try:
            first, second = await reader.readexactly(2)
            kind = first & 0x0F
            length = second & 0x7F
            if first & 0x70 or kind not in _OPCODES or bool(second & 0x80) == mask:
                raise Closed("malformed frame")
            if kind >= CLOSE and (not first & 0x80 or length > 125):
                raise Closed("malformed control frame")
            if length == 126:
                (length,) = struct.unpack("!H", await reader.readexactly(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", await reader.readexactly(8))
            if size + length > limit or len(parts) >= _MAX_FRAGMENTS:
                raise Closed("message too large")
            key = await reader.readexactly(4) if second & 0x80 else b""
            payload = await reader.readexactly(length)
        except (asyncio.IncompleteReadError, ConnectionError) as e:
            raise Closed("connection ended") from e
        if key:
            payload = masked(payload, key)
        if kind == CLOSE:
            raise Closed("closed")
        if kind == PING:
            writer.write(frame(PONG, payload, mask=mask))
            # A peer that pings and never reads waits here, not in memory.
            await writer.drain()
            continue
        if kind == PONG:
            continue
        if kind != CONTINUATION:
            if opcode is not None:
                raise Closed("a message inside another")
            opcode = kind
        parts.append(payload)
        size += length
        if first & 0x80:
            if opcode is None:
                raise Closed("continuation with no message")
            return opcode, b"".join(parts)
