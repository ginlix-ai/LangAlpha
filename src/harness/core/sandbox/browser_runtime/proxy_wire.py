"""How a forward proxy reads a request and carries its connection, apart from
which addresses it may connect to.

``forward`` serves one connection: it reads the request, asks its caller to
connect to the host it names (the caller resolves the name, checks every
address and dials one it checked, or names the status to refuse with), and
carries the exchange. A plain-http answer is marked so the client does not
reuse the connection, as the request asked the server not to.

Stdlib only, importing nothing of the package: the browser's proxy
(``proxy.py``) runs it on the computer under the machine's own Python, and
code on the host imports it for forward proxies of its own.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Coroutine
from dataclasses import dataclass
from typing import Any, Callable, Tuple, Union
from urllib.parse import urlsplit

#: The longest request or response head read; a reader on either side of the
#: proxy is opened with it.
HEAD_LIMIT = 256 * 1024
_READ_BYTES = 256 * 1024
_DIAL_TIMEOUT_S = 10.0
_HOP_BY_HOP = frozenset({b"connection", b"keep-alive", b"proxy-connection", b"proxy-authorization"})

Streams = Tuple[asyncio.StreamReader, asyncio.StreamWriter]
#: ``(host, port)`` to the connection made there, or the status to refuse with.
Connect = Callable[[str, int], Awaitable[Union[Streams, bytes]]]


@dataclass(frozen=True)
class Request:
    """Where a request asks to go, and for plain HTTP the head to send there."""

    host: str
    port: int
    head: bytes | None = None


def parse_head(head: bytes) -> Request | bytes:
    """The request a proxy head asks for, or the status to refuse it with.

    ``CONNECT host:port`` opens a tunnel (HTTPS and every WebSocket); anything
    else must name an ``http://`` URL, which is sent on in origin form asking
    the server to close after its answer, so no second request rides a
    connection made for another host.
    """
    if not head.endswith(b"\r\n\r\n"):
        return b"400 Bad Request"
    lines = head[: -len(b"\r\n\r\n")].split(b"\r\n")
    # A bare CR or LF is a line break to some parsers and not to others.
    if any(b"\r" in line or b"\n" in line for line in lines):
        return b"400 Bad Request"
    parts = lines[0].split(b" ")
    if len(parts) != 3 or not parts[2].startswith(b"HTTP/1."):
        return b"400 Bad Request"
    method, target, version = parts
    try:
        text = target.decode("ascii")
    except UnicodeDecodeError:
        return b"400 Bad Request"
    if method == b"CONNECT":
        host, _, port = text.rpartition(":")
        if host.startswith("[") and host.endswith("]"):
            host = host[1:-1]
        if not host or not port.isdigit() or not 0 < int(port) < 65536:
            return b"400 Bad Request"
        return Request(host, int(port))
    try:
        url = urlsplit(text)
        port = url.port or 80
    except ValueError:
        return b"400 Bad Request"
    if url.scheme.lower() != "http" or not url.hostname or url.username is not None:
        return b"400 Bad Request"
    kept = []
    upgrade = False
    for line in lines[1:]:
        name, colon, _ = line.partition(b":")
        if not colon or line[:1] in (b" ", b"\t"):
            return b"400 Bad Request"
        name = name.strip().lower()
        upgrade = upgrade or name == b"upgrade"
        if name not in _HOP_BY_HOP:
            kept.append(line)
    origin_form = (url.path or "/") + (f"?{url.query}" if url.query else "")
    connection = b"Connection: Upgrade" if upgrade else b"Connection: close"
    sent = [method + b" " + origin_form.encode() + b" " + version, *kept, connection]
    return Request(url.hostname, port, b"\r\n".join(sent) + b"\r\n\r\n")


def closing(head: bytes) -> bytes:
    """A response head that tells the client not to reuse this connection."""
    lines = head[: -len(b"\r\n\r\n")].split(b"\r\n")
    kept = [lines[0]] + [
        line for line in lines[1:] if line.partition(b":")[0].strip().lower() not in _HOP_BY_HOP
    ]
    return b"\r\n".join([*kept, b"Connection: close"]) + b"\r\n\r\n"


def _status(head: bytes) -> int:
    try:
        return int(head.split(b" ", 2)[1])
    except (IndexError, ValueError):
        return 0


async def answer(writer: asyncio.StreamWriter, status: bytes) -> None:
    """Answer with *status* and nothing else, and close."""
    writer.write(b"HTTP/1.1 " + status + b"\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
    try:
        await writer.drain()
    except OSError:
        pass
    writer.close()


async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, half_close: bool = False) -> None:
    """Copy *reader* to *writer* until it ends. With *half_close* its end only
    ends the writing side, and the caller closes both; else the writer closes."""
    try:
        while data := await reader.read(_READ_BYTES):
            writer.write(data)
            await writer.drain()
        if half_close and writer.can_write_eof():
            writer.write_eof()
    except (OSError, asyncio.CancelledError):
        writer.close()
        return
    if not half_close:
        writer.close()


async def dial(addresses: list[str], port: int) -> Streams:
    """A connection to the first of *addresses* that answers, by address only.
    Raises the last address's error when none does."""
    error: BaseException = OSError("no address to dial")
    for address in addresses:
        try:
            return await asyncio.wait_for(
                asyncio.open_connection(address, port, limit=HEAD_LIMIT), _DIAL_TIMEOUT_S
            )
        except (OSError, asyncio.TimeoutError) as e:
            error = e
    raise error


async def forward(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    connect: Connect,
    *,
    idle_s: float,
) -> None:
    """Serve one proxy connection, its head awaited ``idle_s`` at most, going
    where *connect* connects it."""
    try:
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), idle_s)
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError, OSError):
        writer.close()
        return
    request = parse_head(head)
    if isinstance(request, bytes):
        await answer(writer, request)
        return
    upstream = await connect(request.host, request.port)
    if isinstance(upstream, bytes):
        await answer(writer, upstream)
        return
    up_reader, up_writer = upstream
    sending = pipe(reader, up_writer, half_close=True)
    if request.head is None:
        writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        answering = pipe(up_reader, writer, half_close=True)
    else:
        up_writer.write(request.head)
        answering = _answer_from(up_reader, writer)
    try:
        await _both_ways(sending, answering, idle_s)
    finally:
        for w in (writer, up_writer):
            w.close()


async def _both_ways(
    sending: Coroutine[Any, Any, None], answering: Coroutine[Any, Any, None], idle_s: float
) -> None:
    """Carry both directions until both end, the second given ``idle_s`` once
    the first has: a request the client gave up on, to a server that never
    answers, would otherwise hold both sockets as long as the proxy runs. A
    long poll is unbounded while the client still holds its side open."""
    tasks = {asyncio.ensure_future(sending), asyncio.ensure_future(answering)}
    try:
        _done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        if pending:
            await asyncio.wait(pending, timeout=idle_s)
    finally:
        for task in tasks:
            task.cancel()


async def _answer_from(up_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """The server's answer, its final head marked to close the connection."""
    try:
        while True:
            head = await up_reader.readuntil(b"\r\n\r\n")
            status = _status(head)
            if 100 <= status < 200 and status != 101:
                writer.write(head)
                continue
            writer.write(head if status == 101 else closing(head))
            break
    except asyncio.IncompleteReadError as e:
        writer.write(e.partial)
        writer.close()
        return
    except (asyncio.LimitOverrunError, OSError):
        writer.close()
        return
    await pipe(up_reader, writer, half_close=True)
