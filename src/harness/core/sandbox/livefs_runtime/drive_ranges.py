"""Ranged reads of a large file's bytes, and the PUT of one part of a save,
over kept-alive connections: the one HTTP path for both of a version's
routes (a signed link on the store, or the server's own ``content`` route),
which differ only in the URL and headers they send.

One call is one request. A range cut off part way leaves its ``Span`` at the
byte it reached, so whoever asks again (``drive_source``, which owns the
waits and the deadline) asks only for the rest. Both routes answer a range
with a 206, the whole file's too, so a 200 is not theirs: it is handed back
unread, to be asked for again.
"""

from __future__ import annotations

import contextlib
import errno
import http.client
import select
import threading
import time
import urllib.parse
from collections.abc import Callable, Iterator
from dataclasses import dataclass

from .remote import IDLE_S, fail, tls_context

TIMEOUT_S = 60.0
#: A refusal body larger than this is not read: the connection is closed.
REFUSAL_MAX = 1 << 20

_Key = tuple[str, str, int | None]


class Lost(OSError):
    """No answer, or one cut short. What was handed over before stands, and
    the rest may be asked for again. ``met``: what is said of it in the log."""

    def __init__(self, met: str = "no answer") -> None:
        super().__init__(errno.EIO, "no answer, or one cut short")
        self.met = met


@dataclass
class Span:
    """What a ranged read still wants: ``at`` moves on with every byte handed
    over."""

    at: int
    end: int


class Connections:
    """Kept-alive connections per host, at most ``keep`` idle."""

    def __init__(self, timeout: float = TIMEOUT_S, keep: int = 32) -> None:
        self._timeout = timeout
        self._keep = keep
        self._mu = threading.Lock()
        self._idle: dict[_Key, list[tuple[http.client.HTTPConnection, float]]] = {}

    def _new(self, key: _Key) -> http.client.HTTPConnection:
        scheme, host, port = key
        if scheme == "https":
            return http.client.HTTPSConnection(host, port, timeout=self._timeout, context=tls_context())
        return http.client.HTTPConnection(host, port, timeout=self._timeout)

    def take(self, key: _Key) -> http.client.HTTPConnection:
        """The connection used last, when it went idle within ``IDLE_S`` and
        the far side has not closed it: one idle longer may have been dropped
        by a NAT on the way without a word, and a request on it waits out the
        whole timeout."""
        now = time.monotonic()
        stale, found = [], None
        with self._mu:
            pool = self._idle.get(key) or []
            while pool and now - pool[0][1] > IDLE_S:
                stale.append(pool.pop(0)[0])
            while pool and found is None:
                conn = pool.pop()[0]
                if _closed(conn):
                    stale.append(conn)
                else:
                    found = conn
        for conn in stale:
            conn.close()
        return found or self._new(key)

    def give_back(self, key: _Key, conn: http.client.HTTPConnection, resp: http.client.HTTPResponse) -> None:
        if resp.will_close or conn.sock is None:
            conn.close()
            return
        with self._mu:
            pool = self._idle.setdefault(key, [])
            if sum(len(p) for p in self._idle.values()) < self._keep:
                pool.append((conn, time.monotonic()))
                return
        conn.close()


def _closed(conn: http.client.HTTPConnection) -> bool:
    """An idle kept-alive socket that reads as ready holds an EOF or a TLS close."""
    sock = conn.sock
    if sock is None:
        return True
    try:
        return bool(select.select([sock], [], [], 0)[0])
    except (OSError, ValueError):
        return True


@dataclass(frozen=True)
class Answer:
    """What a ranged read was answered with when it was not the range: the
    status, and the body of a refusal small enough to read."""

    status: int
    body: bytes = b""
    retry_after: float | None = None


def retry_after(resp: http.client.HTTPResponse) -> float | None:
    """The seconds a busy far side asked to be left alone, when it said."""
    try:
        return max(float(resp.getheader("Retry-After") or ""), 0.0)
    except ValueError:
        return None


@contextlib.contextmanager
def _answered() -> Iterator[None]:
    """The far side failing to answer is ``Lost``; the sink's own errors,
    raised outside this, are not."""
    try:
        yield
    except (OSError, http.client.HTTPException):
        raise Lost() from None


def _is_range(header: str | None, start: int, end: int) -> bool:
    """Whether a 206's ``Content-Range`` names exactly ``start`` to ``end``."""
    unit, _, rest = (header or "").strip().partition(" ")
    span = rest.partition("/")[0]
    return unit.lower() == "bytes" and span == f"{start}-{end - 1}"


def _split(url: str) -> tuple[_Key, str]:
    parts = urllib.parse.urlsplit(url)
    return (parts.scheme, parts.hostname or "", parts.port), parts.path + (f"?{parts.query}" if parts.query else "")


def get_range(conns: Connections, url: str, headers: dict, want: Span,
              sink: Callable[[int, memoryview], None], buf: memoryview) -> Answer | None:
    """One request for ``want``, each chunk handed to ``sink(offset, chunk)``
    as it arrives; None once all of it did, ``Lost`` when the far side stopped
    short. Any other answer is returned, unread past ``REFUSAL_MAX``: a 200
    too, since it names no range and may be a proxy's own page."""
    key, target = _split(url)
    conn = conns.take(key)
    try:
        with _answered():
            conn.request("GET", target, headers={**headers, "Range": f"bytes={want.at}-{want.end - 1}"})
            resp = conn.getresponse()
        if resp.status != 206:
            body = b""
            if resp.status != 200 and (resp.length or 0) <= REFUSAL_MAX:
                with _answered():
                    # No length said (chunked): read no more than the cap either.
                    body = resp.read(REFUSAL_MAX + 1)
            if resp.isclosed() and len(body) <= REFUSAL_MAX:
                conns.give_back(key, conn, resp)
            else:
                conn.close()
            return Answer(resp.status, body[:REFUSAL_MAX], retry_after(resp))
        if not _is_range(resp.getheader("Content-Range"), want.at, want.end):
            # As many bytes from elsewhere in the file are not these.
            raise fail(errno.EIO)
        while want.at < want.end:
            with _answered():
                n = resp.readinto(buf[: min(len(buf), want.end - want.at)])
            if not n:
                raise Lost()
            sink(want.at, buf[:n])
            want.at += n
    except BaseException:
        conn.close()
        raise
    if resp.isclosed():
        conns.give_back(key, conn, resp)
    else:
        conn.close()  # more came than the range it named
    return None


def put(conns: Connections, url: str, headers: dict, body: bytes) -> int:
    """PUT ``body`` to a signed address: exactly its bytes, the headers the
    server named, no credentials. The status, or 0 when nothing answered. A
    PUT is not sent again here; the caller decides."""
    key, target = _split(url)
    conn = conns.take(key)
    try:
        conn.request("PUT", target, body=body, headers={**headers, "Content-Length": str(len(body))})
        resp = conn.getresponse()
    except (OSError, http.client.HTTPException):
        conn.close()
        return 0
    try:
        resp.read()
    except (OSError, http.client.HTTPException):
        # Answered, then cut short: the status stands; the connection goes.
        conn.close()
        return resp.status
    conns.give_back(key, conn, resp)
    return resp.status
