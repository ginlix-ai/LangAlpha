"""Chrome's DevTools from the bridge's event loop, where the video follows the
browser's tabs and passes a person's input to the page they see.

``devtools`` makes calls one at a time from a thread that waits for each; this
keeps many in flight and hears Chrome's events as they come, over one browser
connection with a flat session per tab.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
from collections.abc import Callable
from urllib.parse import urlsplit

from .websocket import TEXT, Closed, accept_key, frame, read_message

#: Chrome's own messages run to a few MB (a large page's target info, a
#: screenshot some other client asked for); nothing larger is read.
_MESSAGE_LIMIT = 64 * 1024 * 1024
_HANDSHAKE_S = 5.0

Event = Callable[[str, dict, "str | None"], None]


class CdpError(Exception):
    """Chrome refused a call, or the connection ended before it answered."""


class Cdp:
    """One browser-level DevTools connection. *on_event* hears every event,
    with its method, params and the tab session it came from (None for the
    browser's own)."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, on_event: Event) -> None:
        self._reader = reader
        self._writer = writer
        self._on_event = on_event
        self._next_id = 0
        self._pending: dict[int, asyncio.Future] = {}
        self.closed = asyncio.Event()
        self._task = asyncio.get_running_loop().create_task(self._read())

    @classmethod
    async def connect(cls, url: str, on_event: Event) -> Cdp:
        address = urlsplit(url)
        if address.scheme != "ws" or address.hostname not in ("127.0.0.1", "localhost", "::1") or not address.port:
            raise CdpError("not a local DevTools address")
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(address.hostname, address.port, limit=1 << 20), _HANDSHAKE_S
        )
        key = base64.b64encode(os.urandom(16))
        # No Origin: Chrome refuses one it was not told to allow.
        writer.write(
            f"GET {address.path or '/'} HTTP/1.1\r\nHost: {address.hostname}:{address.port}\r\n"
            f"Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key.decode()}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n".encode()
        )
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _HANDSHAKE_S)
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError) as e:
            writer.close()
            raise CdpError("DevTools did not answer") from e
        if b" 101 " not in head.split(b"\r\n", 1)[0] + b" " or accept_key(key) not in head:
            writer.close()
            raise CdpError("DevTools refused the connection")
        return cls(reader, writer, on_event)

    def send(self, method: str, params: dict | None = None, session: str | None = None) -> asyncio.Future:
        """Send *method* without waiting: the future holds its result, or the
        refusal, for a caller that wants it. A person's input goes so, in the
        order it came, never behind the round trip of the one before."""
        self._next_id += 1
        message: dict[str, object] = {"id": self._next_id, "method": method, "params": params or {}}
        if session is not None:
            message["sessionId"] = session
        answer = asyncio.get_running_loop().create_future()
        if self.closed.is_set():
            answer.set_exception(CdpError("DevTools closed the connection"))
            answer.exception()
            return answer
        self._pending[self._next_id] = answer
        self._writer.write(frame(TEXT, json.dumps(message).encode(), mask=True))
        # Retrieved here, so an answer no one awaits never warns as never read.
        answer.add_done_callback(lambda done: done.cancelled() or done.exception())
        return answer

    async def call(self, method: str, params: dict | None = None, session: str | None = None, timeout: float = 10.0) -> dict:
        """Chrome's result for *method*."""
        try:
            return await asyncio.wait_for(self.send(method, params, session), timeout)
        except asyncio.TimeoutError as e:
            raise CdpError(f"{method} did not answer") from e

    async def close(self) -> None:
        self._writer.close()
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)

    async def _read(self) -> None:
        try:
            while True:
                _, data = await read_message(self._reader, self._writer, limit=_MESSAGE_LIMIT, mask=True)
                try:
                    message = json.loads(data)
                except ValueError:
                    continue
                if not isinstance(message, dict):
                    continue
                if "id" in message:
                    answer = self._pending.pop(message["id"], None)
                    if answer is None or answer.done():
                        continue
                    if "error" in message:
                        error = message["error"]
                        answer.set_exception(CdpError(str(error.get("message", "refused") if isinstance(error, dict) else error)))
                    else:
                        result = message.get("result")
                        answer.set_result(result if isinstance(result, dict) else {})
                elif isinstance(message.get("method"), str):
                    params = message.get("params")
                    session = message.get("sessionId")
                    self._on_event(message["method"], params if isinstance(params, dict) else {}, session if isinstance(session, str) else None)
        except (Closed, OSError):
            pass
        finally:
            self.closed.set()
            for answer in self._pending.values():
                if not answer.done():
                    answer.set_exception(CdpError("DevTools closed the connection"))
            self._pending.clear()
            self._writer.close()
