"""The calls the runtime makes to Chrome itself, over its DevTools socket.

The engine drives pages; a call it has no command for, or one whose command
loses what is passed (its cookie import keeps only names and values), goes here.
Chrome's DevTools listens on loopback only, so this is a plain WebSocket client
with nothing to negotiate.
"""

from __future__ import annotations

import json
import socket
import struct
import time
from collections.abc import Iterator
from contextlib import contextmanager
from functools import partial
from typing import Protocol

from .websocket import CLOSE, PING, PONG, TEXT, Refused, accepted, frame, masked, upgrade


class DevToolsError(Exception):
    """Chrome refused a call, or the socket ended before it answered."""


class DevTools:
    """One connection to a browser's DevTools, for calls made in turn."""

    def __init__(self, url: str, timeout: float) -> None:
        try:
            address, request, key = upgrade(url)
        except Refused as e:
            raise DevToolsError(str(e)) from e
        self._sock = socket.create_connection(address, timeout=timeout)
        self._timeout = timeout
        self._next_id = 0
        self._buffer = b""
        try:
            self._sock.sendall(request)
            if not accepted(self._until(b"\r\n\r\n"), key):
                raise DevToolsError("DevTools refused the connection")
        except BaseException:
            self._sock.close()
            raise

    def __enter__(self) -> DevTools:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        try:
            self._send(CLOSE, b"")
        except OSError:
            pass
        self._sock.close()

    def call(self, method: str, params: dict[str, object] | None = None, session: str | None = None) -> dict[str, object]:
        """Chrome's result for *method*, or ``DevToolsError`` with its message;
        sent to a page's flattened *session* (``in_page``) where one is named.
        ``TimeoutError`` once the connection's timeout has passed in all, since
        a tab's events, a screencast's among them, keep each read short."""
        deadline = time.monotonic() + self._timeout
        self._next_id += 1
        call_id = self._next_id
        message: dict[str, object] = {"id": call_id, "method": method, "params": params or {}}
        if session is not None:
            message["sessionId"] = session
        self._send(TEXT, json.dumps(message).encode())
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError(f"DevTools did not answer {method}")
            self._sock.settimeout(left)
            message = json.loads(self._message())
            if message.get("id") != call_id:
                # An event, which nothing here subscribed to.
                continue
            if "error" in message:
                raise DevToolsError(str(message["error"].get("message", "refused")))
            result = message.get("result")
            return result if isinstance(result, dict) else {}

    def event(self) -> dict[str, object]:
        """Chrome's next event, waiting for as long as the connection lasts. With
        no time limit: one that ran out partway through a message would leave
        the rest of it to be read as the next."""
        self._sock.settimeout(None)
        while True:
            message = json.loads(self._message())
            if isinstance(message, dict) and "method" in message and "id" not in message:
                return message

    def _send(self, opcode: int, payload: bytes) -> None:
        self._sock.sendall(frame(opcode, payload, mask=True))

    def _message(self) -> bytes:
        """The next whole text message, answering pings on the way."""
        parts: list[bytes] = []
        while True:
            first, second = self._read(2)
            opcode = first & 0x0F
            size = second & 0x7F
            if size == 126:
                (size,) = struct.unpack("!H", self._read(2))
            elif size == 127:
                (size,) = struct.unpack("!Q", self._read(8))
            mask = self._read(4) if second & 0x80 else b""
            payload = self._read(size)
            if mask:
                payload = masked(payload, mask)
            if opcode == CLOSE:
                raise DevToolsError("DevTools closed the connection")
            if opcode == PING:
                self._send(PONG, payload)
                continue
            if opcode == PONG:
                continue
            parts.append(payload)
            if first & 0x80:
                return b"".join(parts)

    def _read(self, size: int) -> bytes:
        while len(self._buffer) < size:
            chunk = self._sock.recv(max(size - len(self._buffer), 1 << 16))
            if not chunk:
                raise DevToolsError("DevTools closed the connection")
            self._buffer += chunk
        data, self._buffer = self._buffer[:size], self._buffer[size:]
        return data

    def _until(self, end: bytes) -> bytes:
        while end not in self._buffer:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise DevToolsError("DevTools closed the connection")
            self._buffer += chunk
        head, _, self._buffer = self._buffer.partition(end)
        return head


class PageCall(Protocol):
    """``DevTools.call`` into one page's session."""

    def __call__(self, method: str, params: dict[str, object] | None = None) -> dict[str, object]: ...


@contextmanager
def page_session(address: str, target: str, timeout: float) -> Iterator[PageCall]:
    """Calls into *target*'s page, over the browser's DevTools at *address*: a
    session attached to the page on that one connection, which ends with it.
    Chrome also serves each page on an address of its own, but the desktop
    app's gate serves only the browser's, so every page call goes this way.
    Raises as ``DevTools`` does, but ``DevToolsError`` where no session could
    be had in time, so a timeout always comes from a call made in the page."""
    try:
        browser = DevTools(address, timeout)
    except TimeoutError as e:
        raise DevToolsError("DevTools did not answer") from e
    with browser:
        try:
            attached = browser.call("Target.attachToTarget", {"targetId": target, "flatten": True})
        except TimeoutError as e:
            raise DevToolsError("the page did not attach in time") from e
        session = attached.get("sessionId")
        if not isinstance(session, str):
            raise DevToolsError("no session on the page")
        yield partial(browser.call, session=session)


def in_page(
    address: str, target: str, method: str, timeout: float, params: dict[str, object] | None = None
) -> dict[str, object]:
    """*method*'s result in *target*'s page (``page_session``)."""
    with page_session(address, target, timeout) as call:
        return call(method, params)


def page_id(info: object) -> str | None:
    """The id of the tab a DevTools target *info* describes, or None for a
    target that is no tab (a worker, a frame, a page Chrome renders ahead of
    a link no one has followed yet)."""
    if not isinstance(info, dict) or info.get("type") != "page" or info.get("subtype") == "prerender":
        return None
    target = info.get("targetId")
    return target if isinstance(target, str) else None
